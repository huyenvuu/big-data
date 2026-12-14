"""The exported delay model gives the probabilities of the Spark pipeline, without Spark."""

import datetime as dt
import json
import random

import pandas as pd
import pytest
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from ml import delay_prediction, portable


def training_rows(n=1500, seed=7):
    """Random flights with the model's features; delays follow the hour and the route rate."""
    rng = random.Random(seed)
    rows = []
    for _ in range(n):
        dep_hour = rng.randrange(0, 20)  # hours 20-23 are never seen in training
        route_rate = rng.random() * 0.5
        row = {
            "Month": rng.randint(1, 12), "DayOfWeek": rng.randint(1, 7), "dep_hour": dep_hour,
            "arr_hour": rng.randrange(0, 24), "Distance": rng.uniform(100, 2500),
            "CRSElapsedTime": rng.uniform(40, 360), "origin_hour_departures": rng.randint(1, 60),
            "dest_hour_arrivals": rng.randint(1, 60),
        }
        for name in delay_prediction.HISTORY_KEYS:
            row[name] = rng.random() * 0.4
        row["route_rate"] = route_rate
        row["label"] = float(rng.random() < 0.1 + route_rate + dep_hour / 60)
        rows.append(row)
    return pd.DataFrame(rows)


@pytest.fixture(scope="module")
def fitted(spark):
    frame = spark.createDataFrame(training_rows())
    for column in delay_prediction.CALENDAR:
        frame = frame.withColumn(column, F.col(column).cast("int"))
    return delay_prediction.logistic_pipeline().fit(frame)


def lookups():
    keys = {
        "airline_rate": {"Reporting_Airline": ["DL"]},
        "origin_rate": {"Origin": ["ATL"]},
        "dest_rate": {"Dest": ["JFK"]},
        "origin_hour_rate": {"Origin": ["ATL"], "dep_hour": [8]},
        "dest_hour_rate": {"Dest": ["JFK"], "arr_hour": [11]},
        "route_rate": {"Origin": ["ATL"], "Dest": ["JFK"]},
        "airline_origin_rate": {"Reporting_Airline": ["DL"], "Origin": ["ATL"]},
        "flight_rate": {"Reporting_Airline": ["DL"], "Flight_Number_Reporting_Airline": ["123"],
                        "Origin": ["ATL"], "Dest": ["JFK"]},
    }
    tables = {f"history/{name}.csv": pd.DataFrame({**columns, "rate": [0.11 + 0.03 * i]})
              for i, (name, columns) in enumerate(keys.items())}
    tables["routes.csv"] = pd.DataFrame({"Origin": ["ATL"], "Dest": ["JFK"], "Distance": [760.0],
                                         "CRSElapsedTime": [135.0]})
    tables["origin_hour.csv"] = pd.DataFrame({"Origin": ["ATL"], "dep_hour": [8], "departures": [41.5]})
    tables["dest_hour.csv"] = pd.DataFrame({"Dest": ["JFK"], "arr_hour": [11], "arrivals": [22.0]})
    return tables


@pytest.fixture(scope="module")
def exported(fitted, tmp_path_factory):
    folder = tmp_path_factory.mktemp("portable")
    spec = delay_prediction.portable_spec(fitted)
    sets = {2025: ((2022, 2024), 0.19, lookups()), 2024: ((2021, 2023), 0.2, lookups())}
    about = {"model": "Logistic regression", "best_model": "Logistic regression", "version": "test", "threshold": 0.3}
    delay_prediction.write_portable(str(folder), spec, sets, about)
    return folder


FLIGHTS = [
    # airline, number, origin, dest, date, departure, arrival
    ("DL", 123, "ATL", "JFK", dt.date(2025, 7, 19), 815, 1105),  # every lookup known
    ("UA", 9, "SFO", "ORD", dt.date(2025, 1, 6), 2230, 455),     # nothing known, an hour unseen in training
    ("DL", 77, "ATL", "BOS", dt.date(2025, 12, 31), 1959, 2310),  # partly known
]


def spark_probability(spark, model, values):
    frame = spark.createDataFrame(pd.DataFrame([values]))
    for column in delay_prediction.CALENDAR:
        frame = frame.withColumn(column, F.col(column).cast("int"))
    scored = model.transform(frame).withColumn("p", vector_to_array("probability")[1])
    return scored.first()["p"]


def test_portable_matches_spark(spark, fitted, exported):
    model = portable.load(str(exported))
    for flight in FLIGHTS:
        found = model.predict(*flight)
        assert found["probability"] == pytest.approx(spark_probability(spark, fitted, found["inputs"]), abs=1e-6)
        assert found["delayed"] == (found["probability"] >= 0.3)


def test_unknown_groups_fall_back_to_the_overall_rate(exported):
    inputs = portable.load(str(exported)).predict(*FLIGHTS[1])["inputs"]
    assert inputs["route_rate"] == pytest.approx(0.19)
    assert (inputs["Distance"], inputs["origin_hour_departures"]) == (0.0, 0.0)
    assert inputs["dep_hour"] == 22 and inputs["arr_hour"] == 4


def test_an_unseen_hour_has_no_coefficient(fitted):
    spec = delay_prediction.portable_spec(fitted)
    assert "22" not in spec["categorical"]["dep_hour"]
    assert "19" in spec["categorical"]["dep_hour"]
    assert list(spec["numeric"]) == delay_prediction.NUMERIC + list(delay_prediction.HISTORY_KEYS)


def test_each_target_year_keeps_its_own_tables(exported):
    with open(exported / "model.json", encoding="utf-8") as f:
        about = json.load(f)
    assert (about["target_year"], about["history_years"], about["version"]) == (2025, [2022, 2024], "test")
    assert (exported / "by_year" / "2024" / "history" / "route_rate.csv").is_file()
    with open(exported / "by_year" / "2024" / "set.json", encoding="utf-8") as f:
        assert json.load(f)["history_years"] == [2021, 2023]


def test_lookup_rates_are_those_the_training_used(spark):
    """A flight of 2024 gets the same history rates from the tables as with_history() gives it."""
    rows = []
    arrival = {"123": 1100, "456": 1200}  # tells the two flights apart in with_history()'s output
    for year, delayed in ((2021, 1.0), (2022, 0.0), (2023, 0.0), (2024, 1.0)):
        for i in range(4):
            number = "123" if i < 2 else "456"
            rows.append((year, 1, dt.date(year, 1, 3 + i), 3, "DL", number, "ATL", "JFK",
                         800 + i, arrival[number], 760.0, 135.0, 0.0, 0.0, delayed if i else 1.0))
    columns = ("Year int, Month int, FlightDate date, DayOfWeek int, Reporting_Airline string, "
               "Flight_Number_Reporting_Airline string, Origin string, Dest string, CRSDepTime int, CRSArrTime int, "
               "Distance double, CRSElapsedTime double, Cancelled double, Diverted double, ArrDel15 double")
    flights = spark.createDataFrame(rows, columns)
    completed = delay_prediction.prepare(flights)
    trained = delay_prediction.with_history(completed, 2024).collect()
    overall, tables = delay_prediction.lookup_tables(flights, completed, (2021, 2023))
    assert overall == pytest.approx(6 / 12)  # all of 2021, the first flight of 2022 and of 2023
    rates = tables["history/flight_rate.csv"].set_index("Flight_Number_Reporting_Airline")["rate"]
    route = tables["history/route_rate.csv"]["rate"].iloc[0]
    for row in trained:
        number = "123" if row["arr_hour"] == 11 else "456"
        assert row["flight_rate"] == pytest.approx(rates[number])
        assert row["route_rate"] == pytest.approx(route)
    assert tables["origin_hour.csv"]["departures"].tolist() == [1.0]  # one 8 o'clock departure a day
