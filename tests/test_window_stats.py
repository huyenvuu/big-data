"""The streaming job, fed from files in place of Kafka: one file is one micro-batch."""

import datetime as dt
import glob
import json
import os

import pytest
from pyspark.sql import functions as F

from aviation_stack.flight_schema import parse_events
from streaming import replay, verify, window_stats

AIRPORTS = ["ATL", "JFK"]


def message(number, hhmm, delay=0.0, cancelled=0.0, origin="ATL", dest="JFK", day=19):
    return replay.to_event({
        "FlightDate": dt.date(2024, 7, day), "Reporting_Airline": "DL",
        "Flight_Number_Reporting_Airline": str(number), "Origin": origin, "Dest": dest,
        "CRSDepTime": hhmm, "DepDelay": None if cancelled else delay, "CRSArrTime": 2300,
        "ArrDelay": None, "Cancelled": cancelled, "Diverted": 0.0,
    })[1]


def records(spark, messages):
    rows = [(json.dumps(m),) for m in messages]
    return spark.createDataFrame(rows, "value string").withColumn("timestamp", F.current_timestamp())


def test_departures_keep_only_finished_domestic_flights(spark):
    waiting = message(3, 800)
    waiting["flight_status"], waiting["departure"]["actual"] = "scheduled", None
    codeshare = message(4, 800)
    codeshare["flight"]["codeshared"] = {"airline_iata": "AF"}
    sent = [message(1, 800), message(2, 800, cancelled=1.0), message(5, 800, dest="CDG"), waiting, codeshare]
    found = window_stats.departures(parse_events(records(spark, sent)), AIRPORTS)
    assert sorted(r["flight"] for r in found.collect()) == ["DL1", "DL2"]


def test_airport_window_counts(spark):
    sent = [message(1, 800), message(2, 810, delay=30.0), message(3, 820, cancelled=1.0), message(4, 905)]
    flights = window_stats.departures(parse_events(records(spark, sent)), AIRPORTS)
    rows = {r["window_start"].hour: r for r in window_stats.airport_windows(flights).collect()}
    eight = rows[8]
    assert (eight["flights"], eight["cancelled"], eight["departures"], eight["delayed15"]) == (3, 1, 2, 1)
    assert eight["delay15_rate"] == pytest.approx(0.5)
    assert eight["avg_delay_minutes"] == pytest.approx(15.0)
    assert rows[9]["flights"] == 1


def test_airline_window_slides(spark):
    flights = window_stats.departures(parse_events(records(spark, [message(1, 800)])), AIRPORTS)
    starts = sorted(r["window_start"].hour for r in window_stats.airline_windows(flights).collect())
    assert starts == [6, 7, 8]


def test_alerts_compare_with_the_airport_baseline(spark):
    routes = spark.createDataFrame(
        [("ATL", "JFK", 100, 0.2, 0.01), ("ATL", "BOS", 300, 0.2, 0.01)],
        "origin string, dest string, flights long, dep_delay15_rate double, cancel_rate double",
    )
    baseline = window_stats.airport_baseline(routes)
    bad = [message(i, 800, delay=60.0) for i in range(12)]
    flights = window_stats.departures(parse_events(records(spark, bad)), AIRPORTS)
    found = window_stats.alerts(window_stats.airport_windows(flights), baseline).collect()
    assert [r["origin"] for r in found] == ["ATL"]
    few = window_stats.departures(parse_events(records(spark, bad[:5])), AIRPORTS)
    assert window_stats.alerts(window_stats.airport_windows(few), baseline).count() == 0


def run_stream(spark, folder, batches):
    """Write each batch to a file, run both queries over them one file at a time."""
    source = folder / "source"
    source.mkdir()
    for i, batch in enumerate(batches):
        path = source / f"{i:03d}.jsonl"
        path.write_text("".join(json.dumps(m) + "\n" for m in batch), encoding="utf-8")
        os.utime(path, (1_700_000_000 + i, 1_700_000_000 + i))  # read in this order
    events = parse_events(
        spark.readStream.format("text").option("maxFilesPerTrigger", 1).load(str(source))
        .withColumn("timestamp", F.current_timestamp())
    )
    flights = window_stats.deduplicated(window_stats.departures(events, AIRPORTS), "30 minutes")
    output = str(folder / "out")
    os.makedirs(output)
    queries = window_stats.start_queries(flights, output, str(folder / "checkpoint"), trigger={"availableNow": True})
    log = os.path.join(output, "progress.jsonl")
    window_stats.follow(queries, log, duration=120)
    with open(log, encoding="utf-8") as f:
        progress = [json.loads(line) for line in f]
    return spark.read.parquet(os.path.join(output, "airport_windows")), progress


def test_stream_counts_each_departure_once_and_drops_what_is_too_late(spark, tmp_path):
    first = message(1, 800)
    batches = [
        [first, message(2, 815)],
        [first, message(3, 1200)],  # a repeat; the watermark moves to 11:30
        [message(4, 1300)],
        [message(5, 805)],          # five hours old: too late
        [replay.marker(dt.datetime(2024, 7, 19, 13, 0))],
    ]
    windows, progress = run_stream(spark, tmp_path, batches)
    counts = {r["window_start"].hour: r["flights"] for r in windows.filter("origin = 'ATL'").collect()}
    assert counts == {8: 2, 12: 1, 13: 1}
    airport = [p for p in progress if p["query"] == "airport_windows"]
    assert sum(p["dropped_late"] for p in airport) == 1
    assert sum(p["dropped_duplicates"] for p in airport) == 1
    # one folder per micro-batch that produced rows
    assert glob.glob(str(tmp_path / "out" / "airport_windows" / "batch_id=*"))


def test_verification_sees_a_missing_and_a_double_counted_flight(spark):
    sent = [message(1, 800), message(2, 810), message(3, 905)]
    expected = verify.expected_windows(spark, sent + [sent[0]])
    same = verify.compare(expected, verify.expected_windows(spark, sent))
    assert (same["windows"], same["windows_that_differ"], same["windows_over_counted"]) == (2, 0, 0)
    short = verify.compare(expected, verify.expected_windows(spark, sent[1:]))
    assert (short["windows_that_differ"], short["batch_flights"] - short["stream_flights"]) == (1, 1)
    extra = verify.compare(expected, verify.expected_windows(spark, sent + [message(4, 820)]))
    assert extra["windows_over_counted"] == 1
