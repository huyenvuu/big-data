"""The serving layer SQL, run with Spark over a handful of rows."""

import datetime as dt
import json
import os

from pyspark.sql import functions as F

from aviation_stack.flight_schema import keep_us_domestic, load_us_airports, parse_events
from us_bearu_monthly.app import serving_layer

from conftest import FIXTURES

FLIGHTS = (
    "Year int, FlightDate date, Origin string, Dest string, Cancelled double, Diverted double, "
    "DepDel15 double, DepDelay double, CancellationCode string"
)


def build(spark, names):
    tables = {n: n for n in ["flights", "speed_events"] + serving_layer.BATCH_VIEWS + serving_layer.SPEED_VIEWS}
    for name in names:
        spark.sql(serving_layer.render(name, tables)).createOrReplaceTempView(name)


def history(spark):
    day = dt.date(2024, 12, 31)
    spark.createDataFrame([
        (2024, day, "ATL", "JFK", 0.0, 0.0, 1.0, 30.0, None),
        (2024, day, "ATL", "JFK", 1.0, 0.0, None, None, "B"),
        (2024, day, "JFK", "ATL", 0.0, 0.0, 0.0, 0.0, None),
    ], FLIGHTS).createOrReplaceTempView("flights")
    build(spark, serving_layer.BATCH_VIEWS)


def live(day, origin="ATL", dest="JFK", delay=5, status="active", codeshared=None, number="DL1"):
    return {
        "flight_date": day, "flight_status": status,
        "departure": {"iata": origin, "scheduled": day + "T08:00:00+00:00", "delay": delay, "actual": None},
        "arrival": {"iata": dest}, "airline": {"iata": "DL"},
        "flight": {"iata": number, "codeshared": codeshared},
    }


def test_batch_daily_counts(spark):
    history(spark)
    row = spark.table("batch_daily").first()
    assert (row["flights"], row["cancelled"], row["departures"], row["dep_delayed15"]) == (3, 1, 2, 1)
    assert row["cancelled_weather"] == 1


def test_speed_layer_keeps_the_latest_state_and_no_day_is_counted_twice(spark):
    history(spark)
    events = [
        (live("2025-01-02", delay=5), 1),
        (live("2025-01-02", delay=40), 2),                      # the same flight, polled again
        (live("2025-01-02", number="AF9", codeshared="x"), 3),  # codeshare
        (live("2025-01-02", dest="CDG", number="DL2"), 4),      # leaves the country
        (live("2024-12-31", number="DL3"), 5),                  # a day the batch layer already has
    ]
    raw = spark.createDataFrame(
        [(json.dumps(m), dt.datetime(2025, 1, 2, 9, i)) for m, i in events], "value string, timestamp timestamp"
    )
    parse_events(raw).createOrReplaceTempView("speed_events")
    build(spark, serving_layer.SPEED_VIEWS)

    flights = spark.table("speed_flights").filter(F.col("flight_date") == dt.date(2025, 1, 2)).collect()
    assert [(f["flight_iata"], f["departure_delay_minutes"]) for f in flights] == [("DL1", 40)]
    days = {(str(r["flight_date"]), r["layer"]): r["flights"] for r in spark.table("serving_daily").collect()}
    assert days == {("2024-12-31", "batch"): 3, ("2025-01-02", "speed"): 1}


def test_consumer_keeps_only_us_domestic_flights_of_a_real_response(spark):
    with open(os.path.join(FIXTURES, "aviation_sample.json"), encoding="utf-8") as f:
        flights = json.load(f)
    airports = set(load_us_airports())
    expected = sum(f["departure"]["iata"] in airports and f["arrival"]["iata"] in airports for f in flights)
    extra = live("2025-01-02")
    raw = spark.createDataFrame([(json.dumps(m),) for m in flights + [extra]], "value string")
    kept = keep_us_domestic(parse_events(raw.withColumn("timestamp", F.current_timestamp())), sorted(airports))
    assert kept.count() == expected + 1
