"""The speed layer without BigQuery: the topic saved to a folder that the serving layer can read."""

import datetime as dt
import json

import spark_consumer


def messages(spark, flights, minute=0):
    rows = [(json.dumps({"flight_date": "2026-12-13", "flight_status": "scheduled",
                         "departure": {"iata": origin, "scheduled": "2026-12-13T10:00:00+00:00"},
                         "arrival": {"iata": "ATL"}, "flight": {"iata": f"DL{i}"}}),
             dt.datetime(2026, 12, 13, 9, minute)) for i, origin in enumerate(flights)]
    return spark.createDataFrame(rows, "value string, timestamp timestamp")


def test_running_again_replaces_the_folder_and_a_new_topic_adds_one(spark, tmp_path):
    assert spark_consumer.save_to_folder(messages(spark, ["TPA", "CDG"]), str(tmp_path)) == 1  # CDG is not domestic
    assert spark_consumer.save_to_folder(messages(spark, ["TPA", "JFK"]), str(tmp_path)) == 2
    assert spark.read.parquet(str(tmp_path)).count() == 2
    spark_consumer.save_to_folder(messages(spark, ["BOS"], minute=30), str(tmp_path))  # the topic was created again
    assert spark.read.parquet(str(tmp_path)).count() == 3


def test_an_empty_topic_writes_nothing(spark, tmp_path):
    assert spark_consumer.save_to_folder(messages(spark, []), str(tmp_path / "speed")) == 0
    assert not (tmp_path / "speed").exists()
