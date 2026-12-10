import numpy as np
import pandas as pd
import pytest

from ml import anomaly_days, delay_prediction


def test_a_bad_day_stands_out_from_its_season():
    dates = pd.date_range("2018-01-01", "2022-12-31")
    rate = np.full(len(dates), 0.01)
    daily = pd.DataFrame({"flight_date": dates, "cancel_rate": rate, "flights": 1000, "cancelled": 10})
    storm = daily["flight_date"].isin(pd.to_datetime(["2020-07-10", "2020-07-11"]))
    daily.loc[storm, ["cancel_rate", "cancelled"]] = [0.30, 300]
    scored = anomaly_days.seasonal_baseline(daily)
    flagged = anomaly_days.flag(scored)
    assert flagged.sum() == 2
    events = anomaly_days.group_events(scored, flagged)
    assert len(events) == 1
    assert events.iloc[0]["excess_cancellations"] == 580


def test_delay_history_never_uses_the_year_being_predicted(spark):
    rows = []
    for year, delayed in ((2020, 0.0), (2021, 1.0)):
        for i in range(10):
            rows.append((year, "DL", "ATL", "JFK", "1", 8, 10, 7, 3, 500.0, 90.0, 5, 5, delayed))
    columns = (
        "Year int, Reporting_Airline string, Origin string, Dest string, Flight_Number_Reporting_Airline string, "
        "dep_hour int, arr_hour int, Month int, DayOfWeek int, Distance double, CRSElapsedTime double, "
        "origin_hour_departures long, dest_hour_arrivals long, label double"
    )
    features = delay_prediction.with_history(spark.createDataFrame(rows, columns), 2021)
    # every flight of 2021 was late, but its features only know 2020, when none was
    assert features.agg({"airline_rate": "max"}).first()[0] == pytest.approx(0.0)
