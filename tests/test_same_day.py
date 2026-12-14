"""ml.same_day: what a flight may know two hours before it leaves, and that training and the stream agree on it."""

import datetime as dt
import json

import numpy as np
import pandas as pd
import pytest
from pyspark.sql import functions as F

from aviation_stack.flight_schema import parse_events
from ml import same_day, score_stream
from streaming import replay

FLIGHTS = ("id long, t long, arrival_t long, airline string, tail string, origin string, dest string, dep_delay double, "
           "arr_delay double, cancelled double")


def inputs(spark, rows, asking_id):
    events = spark.createDataFrame(rows, FLIGHTS)
    return same_day.features(events, events.filter(F.col("id") == asking_id)).first().asDict()


def test_only_what_had_happened_two_hours_before_counts(spark):
    me = (1, 1000, 1100, "DL", "N1", "ATL", "JFK", 0.0, 0.0, 0.0)  # known at 880, looks back to 700
    rows = [
        me,
        (2, 800, 900, "DL", "N2", "ATL", "BOS", 30.0, 25.0, 0.0),  # left at 830: counts, late
        (3, 860, 960, "DL", "N3", "ATL", "BOS", 0.0, 0.0, 0.0),  # left at 860: counts, on time
        (4, 870, 970, "DL", "N4", "ATL", "BOS", 60.0, 50.0, 0.0),  # left at 930: not yet
        (5, 600, 700, "DL", "N5", "ATL", "BOS", 90.0, 80.0, 0.0),  # left at 690: too long ago
        (6, 750, 850, "DL", "N6", "ATL", "BOS", None, None, 1.0),  # cancelled
        (7, 780, 880, "AA", "N7", "JFK", "ATL", 45.0, 40.0, 0.0),  # from the destination
    ]
    found = inputs(spark, rows, 1)
    assert (found["origin_departures"], found["origin_late_rate"], found["origin_delay"]) == (2, 0.5, 15.0)
    assert found["origin_cancelled"] == 1.0
    assert (found["airline_departures"], found["airline_late_rate"]) == (2, 0.5)
    assert found["dest_late_rate"] == 1.0
    assert found["turnaround"] is None  # no earlier flight of N1


@pytest.mark.parametrize("dep_delay, arr_delay, expected", [
    # due at 800, known at 880
    (10.0, 20.0, (200, 10.0, 20.0, 0)),  # landed at 820
    (50.0, 100.0, (200, 50.0, None, 80)),  # still in the air: at least 80 minutes late
    (200.0, 190.0, (200, None, None, 80)),  # has not even left
])
def test_the_aircrafts_previous_flight_is_seen_as_far_as_it_got(spark, dep_delay, arr_delay, expected):
    rows = [(1, 1000, 1100, "DL", "N1", "ATL", "JFK", 0.0, 0.0, 0.0),
            (2, 700, 800, "DL", "N1", "BOS", "ATL", dep_delay, arr_delay, 0.0)]
    found = inputs(spark, rows, 1)
    assert (found["turnaround"], found["inbound_dep_delay"], found["inbound_arr_delay"], found["inbound_overdue"]) == expected


def bts(origin, dest, dep, arr, elapsed, delay=7.0, number="1", tail="N9"):
    return {"Year": 2024, "Month": 7, "FlightDate": dt.date(2024, 7, 19), "Reporting_Airline": "DL",
            "Flight_Number_Reporting_Airline": number, "Origin": origin, "Dest": dest, "CRSDepTime": dep, "DepDelay": delay,
            "CRSArrTime": arr, "ArrDelay": 3.0, "Cancelled": 0.0, "Diverted": 0.0, "CRSElapsedTime": float(elapsed),
            "Tail_Number": tail}


# ORD is an hour behind ATL, LAX three
ROWS = [bts("ATL", "ORD", 900, 1000, 120), bts("ATL", "LAX", 800, 1000, 300, number="2"),
        bts("LAX", "ATL", 2330, 700, 270, number="3"), bts("ORD", "LAX", 1200, 1400, 240, number="4", delay=0.0)]


def test_each_airports_clock_is_read_off_the_schedule(spark):
    offsets = same_day.airport_offsets(spark.createDataFrame(pd.DataFrame(ROWS)))
    assert dict(zip(offsets["airport"], offsets["offset"])) == {"ATL": 0.0, "ORD": -60.0, "LAX": -180.0}


def test_the_stream_places_a_flight_as_training_does(spark, tmp_path):
    history = spark.createDataFrame(pd.DataFrame(ROWS)).withColumn("id", F.col("Flight_Number_Reporting_Airline").cast("long"))
    offsets = same_day.airport_offsets(history)
    trained = {r["id"]: r for r in same_day.from_history(history, spark.createDataFrame(offsets)).collect()}

    sent = [(json.dumps(replay.to_event(row)[1]),) for row in ROWS]
    records = spark.createDataFrame(sent, "value string").withColumn("timestamp", F.current_timestamp())
    messages = score_stream.flights(parse_events(records), ["ATL", "ORD", "LAX"])
    job = score_stream.SameDay.__new__(score_stream.SameDay)  # events() needs the offsets only
    job.offsets = offsets
    numbered = {r["id"]: int(r["flight"][2:]) for r in messages.select("id", "flight").collect()}
    streamed = {numbered[r["id"]]: r for r in job.events(messages).collect()}

    assert set(streamed) == set(trained) == {1, 2, 3, 4}
    for number, expected in trained.items():
        for column in same_day.FLIGHT_COLUMNS[1:]:
            assert streamed[number][column] == expected[column], (number, column)


def test_metrics_of_a_ranking_worked_out_by_hand():
    found = same_day.metrics([1, 0, 1, 0], np.array([0.9, 0.8, 0.7, 0.1]))
    assert found["roc_auc"] == pytest.approx(0.75)
    assert found["pr_auc"] == pytest.approx((1 + 2 / 3) / 2)
    assert same_day.metrics([1, 0], np.array([0.5, 0.5]))["roc_auc"] == pytest.approx(0.5)
