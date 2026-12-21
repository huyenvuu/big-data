"""The scoring job, fed from files in place of Kafka: one file is one micro-batch."""

import datetime as dt
import glob
import json
import os

import numpy as np
import pandas as pd
import pytest
from pyspark.sql import functions as F
from test_portable import lookups, training_rows

from aviation_stack.flight_schema import parse_events
from ml import delay_prediction, portable, same_day, score_stream
from streaming import es_sink, replay, replay_events

AIRPORTS = ["ATL", "JFK", "BOS"]
COLUMNS = {
    "flight_date": "date", "flight": "string", "airline": "string", "origin": "string", "dest": "string",
    "scheduled_departure": "timestamp", "delay_probability": "double", "predicted_delayed": "int",
    "arrival_delay_minutes": "int", "model": "string", "model_version": "string", "scored_at": "timestamp",
}


def message(number, hhmm, day=dt.date(2025, 7, 19), dest="JFK", delay=0.0, arrival_delay=12.0):
    return replay.to_event({
        "FlightDate": day, "Reporting_Airline": "DL", "Flight_Number_Reporting_Airline": str(number),
        "Origin": "ATL", "Dest": dest, "CRSDepTime": hhmm, "DepDelay": delay, "CRSArrTime": 1105,
        "ArrDelay": arrival_delay, "Cancelled": 0.0, "Diverted": 0.0,
    })[1]


def lifecycle(number, hhmm, arrival_delay=12.0):
    """The departed and landed messages that streaming.replay_events sends for one flight."""
    (departed, landed), _ = replay_events.lifecycle({
        "FlightDate": dt.date(2025, 7, 19), "Reporting_Airline": "DL", "Tail_Number": "N123DL",
        "Flight_Number_Reporting_Airline": str(number), "Origin": "ATL", "Dest": "JFK", "CRSDepTime": hhmm,
        "DepDelay": 20.0, "CRSArrTime": 1015, "CRSElapsedTime": 135.0, "ArrDelay": arrival_delay,
        "Cancelled": 0.0, "Diverted": 0.0,
    })
    return departed.message, landed.message


@pytest.fixture(scope="module")
def model_folder(spark, tmp_path_factory):
    """A small model saved as ml.delay_prediction saves one, with tables for 2024 and 2025 that differ."""
    folder = tmp_path_factory.mktemp("delay_model")
    frame = spark.createDataFrame(training_rows())
    for column in delay_prediction.CALENDAR:
        frame = frame.withColumn(column, F.col(column).cast("int"))
    fitted = delay_prediction.logistic_pipeline().fit(frame)
    fitted.write().overwrite().save(str(folder / "model"))
    older = lookups()
    older["history/route_rate.csv"]["rate"] = [0.45]
    older["routes.csv"]["Distance"] = [1500.0]
    sets = {2024: ((2021, 2023), 0.3, older), 2025: ((2022, 2024), 0.19, lookups())}
    about = {"model": "Logistic regression", "best_model": "Logistic regression", "version": "v-test", "threshold": 0.3}
    delay_prediction.write_portable(str(folder / "portable"), delay_prediction.portable_spec(fitted), sets, about)
    with open(folder / "run_info.json", "w", encoding="utf-8") as f:
        json.dump({"best_model": "Logistic regression", "threshold": 0.3, "version": "v-test"}, f)
    # The 2024 set as a portable folder of its own, to compute what the job should give
    with open(folder / "portable" / "model.json", encoding="utf-8") as f:
        spec = json.load(f)
    spec.update(target_year=2024, history_years=[2021, 2023], overall_rate=0.3)
    with open(folder / "portable" / "by_year" / "2024" / "model.json", "w", encoding="utf-8") as f:
        json.dump(spec, f)
    return folder


def records(spark, messages):
    rows = [(json.dumps(m),) for m in messages]
    return spark.createDataFrame(rows, "value string").withColumn("timestamp", F.current_timestamp())


def test_each_flight_is_scored_with_the_tables_of_its_year(spark, model_folder):
    model, tables, about = score_stream.load_model(str(model_folder))
    sent = [message(123, 815), message(123, 815, day=dt.date(2024, 7, 19)), message(77, 1959, dest="BOS"),
            message(5, 600, day=dt.date(2023, 3, 1))]
    rows = score_stream.flights(parse_events(records(spark, sent)), AIRPORTS)
    found = {(r["flight"], r["flight_date"].year): r for r in score_stream.score(rows, tables, model, about).collect()}
    assert len(found) == 4

    latest = portable.load(str(model_folder / "portable"))
    older = portable.load(str(model_folder / "portable" / "by_year" / "2024"))
    expected = {
        ("DL123", 2025): latest.predict("DL", 123, "ATL", "JFK", dt.date(2025, 7, 19), 815, 1105),
        ("DL77", 2025): latest.predict("DL", 77, "ATL", "BOS", dt.date(2025, 7, 19), 1959, 1105),
        ("DL123", 2024): older.predict("DL", 123, "ATL", "JFK", dt.date(2024, 7, 19), 815, 1105),
        # nothing before 2024: the oldest tables
        ("DL5", 2023): older.predict("DL", 5, "ATL", "JFK", dt.date(2023, 3, 1), 600, 1105),
    }
    for key, prediction in expected.items():
        assert found[key]["delay_probability"] == pytest.approx(prediction["probability"], abs=1e-6)
        assert found[key]["predicted_delayed"] == int(prediction["delayed"])
    assert found[("DL123", 2024)]["delay_probability"] != pytest.approx(found[("DL123", 2025)]["delay_probability"])

    row = found[("DL123", 2025)]
    assert (row["origin"], row["dest"], row["airline"], row["model"], row["model_version"]) == (
        "ATL", "JFK", "DL", "Logistic regression", "v-test")
    assert row["scheduled_departure"] == dt.datetime(2025, 7, 19, 8, 15)
    assert row["arrival_delay_minutes"] == 12


def test_codeshares_and_foreign_flights_are_not_scored(spark, model_folder):
    model, tables, about = score_stream.load_model(str(model_folder))
    codeshare = message(9, 900)
    codeshare["flight"]["codeshared"] = {"airline_iata": "AF"}
    sent = [message(1, 800), message(2, 800, dest="CDG"), codeshare, replay.marker(dt.datetime(2025, 7, 19, 10))]
    rows = score_stream.flights(parse_events(records(spark, sent)), AIRPORTS)
    assert [r["flight"] for r in score_stream.score(rows, tables, model, about).collect()] == ["DL1"]


def run_stream(spark, folder, model_folder, batches, elasticsearch=None, outcomes=False):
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
    rows = score_stream.flights(events, AIRPORTS)
    scheduled = score_stream.window_stats.deduplicated(rows, "30 minutes")
    model, tables, about = score_stream.load_model(str(model_folder))
    output = str(folder / "out")
    os.makedirs(output)
    checkpoint, trigger = str(folder / "checkpoint"), {"availableNow": True}
    queries = [score_stream.start_query(scheduled, output, checkpoint, model, tables, about, trigger, elasticsearch)]
    if outcomes:
        queries.append(score_stream.start_outcome_query(
            score_stream.arrivals(rows), output, checkpoint, trigger, elasticsearch))
    log = os.path.join(output, "score_progress.jsonl")
    score_stream.window_stats.follow(queries, log, duration=120)
    with open(log, encoding="utf-8") as f:
        progress = [json.loads(line) for line in f]
    return output, progress


@pytest.fixture
def sent(monkeypatch):
    """(index, rows) for every call of to_elasticsearch."""
    calls = []
    monkeypatch.setattr(es_sink, "to_elasticsearch", lambda rows, index, address: calls.append((index, rows.count())))
    return calls


def test_a_repeated_message_is_scored_once(spark, tmp_path, model_folder, sent):
    first = message(1, 800)
    batches = [[first, message(2, 815)], [first, message(3, 1200)], [message(4, 1300)]]
    output, progress = run_stream(spark, tmp_path, model_folder, batches, elasticsearch="localhost:9200")
    predictions = spark.read.parquet(os.path.join(output, "predictions"))
    assert sorted(r["flight"] for r in predictions.collect()) == ["DL1", "DL2", "DL3", "DL4"]
    assert {f.name: f.dataType.simpleString() for f in predictions.schema.fields if f.name != "batch_id"} == COLUMNS
    assert len(glob.glob(os.path.join(output, "predictions", "batch_id=*"))) == 3
    assert sum(p["dropped_duplicates"] for p in progress) == 1
    assert [index for index, _ in sent] == ["aero-delay-predictions"] * 3
    assert sum(count for _, count in sent) == 4


def test_without_the_option_nothing_goes_to_elasticsearch(spark, tmp_path, model_folder, sent):
    output, _ = run_stream(spark, tmp_path, model_folder, [[message(1, 800)]])
    assert sent == []
    assert spark.read.parquet(os.path.join(output, "predictions")).count() == 1


def test_the_arrival_delay_of_the_landed_message_is_kept_for_the_prediction(spark, tmp_path, model_folder, sent):
    departed1, landed1 = lifecycle(1, 800)
    departed2, landed2 = lifecycle(2, 815, arrival_delay=-4.0)
    # The landed message of DL1 is sent twice, as when a replay starts again
    batches = [[departed1, departed2], [landed1], [landed1, landed2]]
    output, progress = run_stream(spark, tmp_path, model_folder, batches, "localhost:9200", outcomes=True)

    # Scored once, at departure, when the arrival is not known yet
    predictions = spark.read.parquet(os.path.join(output, "predictions")).collect()
    assert sorted(r["flight"] for r in predictions) == ["DL1", "DL2"]
    assert all(r["arrival_delay_minutes"] is None for r in predictions)

    found = spark.read.parquet(os.path.join(output, "outcomes"))
    assert {f.name: f.dataType.simpleString() for f in found.schema.fields if f.name != "batch_id"} == {
        "flight_date": "date", "flight": "string", "origin": "string", "arrival_delay_minutes": "int"}
    day = dt.date(2025, 7, 19)
    rows_found = found.select("flight_date", "flight", "origin", "arrival_delay_minutes").collect()
    assert sorted({tuple(r) for r in rows_found}) == [(day, "DL1", "ATL", 12), (day, "DL2", "ATL", -4)]

    # Both go to the same documents: the two predictions once, the arrival delays batch by batch
    assert [index for index, _ in sent] == ["aero-delay-predictions"] * 3
    assert sorted(count for _, count in sent) == [1, 2, 2]


def test_an_arrival_long_after_the_departure_is_not_dropped_as_late(spark, tmp_path, model_folder, sent):
    departed, landed = lifecycle(1, 800)
    # Departures hours later move the watermark past DL1's departure before its landed message comes
    batches = [[departed, lifecycle(2, 1800)[0]], [lifecycle(3, 1900)[0]], [landed]]
    output, _ = run_stream(spark, tmp_path, model_folder, batches, outcomes=True)
    found = spark.read.parquet(os.path.join(output, "outcomes")).collect()
    assert [(r["flight"], r["arrival_delay_minutes"]) for r in found] == [("DL1", 12)]


@pytest.fixture(scope="module")
def with_same_day(model_folder, tmp_path_factory):
    """A tiny ml.same_day model in <model>/same_day: late exactly when the origin has been late lately."""
    work = tmp_path_factory.mktemp("work")
    chance = np.random.default_rng(1)
    for year in (2021, 2022, 2023, 2024):
        numbers = delay_prediction.FEATURES + same_day.SAME_DAY
        frame = pd.DataFrame(chance.random((4000, len(numbers))), columns=numbers)
        frame["Reporting_Airline"], frame["Origin"], frame["Dest"] = "DL", chance.choice(AIRPORTS, 4000), AIRPORTS[0]
        frame["label"] = (frame["origin_late_rate"] > 0.5).astype(float)
        (work / "features" / str(year)).mkdir(parents=True)
        frame.to_parquet(work / "features" / str(year) / "part-0.parquet", index=False)
    pd.DataFrame([(2025, 7, a, 0.0) for a in AIRPORTS], columns=["Year", "Month", "airport", "offset"]).to_csv(
        work / "offsets.csv", index=False)
    same_day.train(str(work), str(model_folder / "same_day"), train_rows=8000)
    return model_folder


def test_the_same_day_model_goes_in_front_and_keeps_the_schedule_one(spark, with_same_day, tmp_path):
    model, tables, about = score_stream.load_model(str(with_same_day))
    today = score_stream.SameDay(str(with_same_day / "same_day"))
    write = score_stream.batch_writer(str(tmp_path), model, tables, about, today=today)
    # The first batch holds a very late departure; the flight of the second leaves five hours after it
    for batch_id, sent in enumerate(([message(1, 800, delay=90.0)], [message(2, 1200)])):
        write(score_stream.flights(parse_events(records(spark, sent)), AIRPORTS), batch_id)
    found = {r["flight"]: r for r in spark.read.parquet(str(tmp_path / "predictions")).collect()}
    assert set(found) == {"DL1", "DL2"}
    assert found["DL2"]["model"] == same_day.NAME
    assert found["DL2"]["delay_probability"] > 0.5  # it saw the late departure of the batch before
    assert 0 < found["DL2"]["schedule_probability"] < 1
    assert "id" not in found["DL2"].asDict()
    assert len(glob.glob(str(tmp_path / "recent" / "batch_id=*"))) == 2


def test_the_same_day_model_hears_of_landings_after_the_departure(spark, with_same_day, tmp_path, monkeypatch):
    model, tables, about = score_stream.load_model(str(with_same_day))
    today = score_stream.SameDay(str(with_same_day / "same_day"))
    write = score_stream.batch_writer(str(tmp_path), model, tables, about, today=today)
    seen = []
    features = same_day.features
    monkeypatch.setattr(same_day, "features", lambda known, asking: seen.append(known.collect()) or features(known, asking))

    departed1, landed1 = lifecycle(1, 800, arrival_delay=40.0)
    departed2 = lifecycle(2, 815)[0]
    batches = [[departed1, departed2], [landed1, lifecycle(3, 1500)[0]]]
    for batch_id, sent in enumerate(batches):
        messages = score_stream.flights(parse_events(records(spark, sent)), AIRPORTS)
        scheduled = messages.filter("status = 'active'")
        write(score_stream.with_final_events(scheduled, messages), batch_id)

    # Still in the air when first seen; DL1's arrival delay once its landing came, DL2 still up
    first, second = ([r["arr_delay"] for r in sorted(rows, key=lambda r: r["t"])] for rows in seen)
    assert first == [score_stream.NOT_LANDED] * 2
    assert second == [40.0, score_stream.NOT_LANDED, score_stream.NOT_LANDED]
    predictions = spark.read.parquet(str(tmp_path / "predictions")).collect()
    assert sorted(r["flight"] for r in predictions) == ["DL1", "DL2", "DL3"]  # a landing is not scored again
