"""The Looker Studio export: scales, date formats and the rows it must drop."""

import datetime as dt

import pandas as pd
import pytest

from looker import export


def write_csv(folder, name, text):
    (folder / f"{name}.csv").write_text(text, encoding="utf-8")


@pytest.fixture
def analytics(tmp_path):
    write_csv(tmp_path, "delays_by_year",
              "Year,total_flights,delay_rate_15min,cancellation_rate\n1987,1000,16.5,2.0\n1988,2000,13.0,1.0\n")
    write_csv(tmp_path, "monthly_trends",
              "Month,total_flights,delay_rate_15min,cancellation_rate\n1,10,18.0,3.0\n12,20,20.0,1.5\n")
    write_csv(tmp_path, "top_airlines",
              "Reporting_Airline,total_flights,delay_rate_15min,cancellation_rate\nWN,5,20.8,1.4\n")
    return tmp_path


def test_percent_becomes_fraction_and_names_are_snake_case(analytics):
    tables = export.build(analytics=str(analytics))
    years = tables["delays_by_year"]
    assert list(years.columns) == ["year", "total_flights", "delay_rate_15min", "cancellation_rate"]
    assert years["delay_rate_15min"].tolist() == [0.165, 0.13]
    assert years["cancellation_rate"].tolist() == [0.02, 0.01]
    assert "airline" in tables["top_airlines"]


def test_monthly_trends_get_month_names(analytics):
    months = export.build(analytics=str(analytics))["monthly_trends"]
    assert months["month_name"].tolist() == ["Jan", "Dec"]


def test_missing_sources_are_skipped(analytics, caplog):
    tables = export.build(analytics=str(analytics))
    assert "top_routes" not in tables
    assert "missing" in caplog.text
    assert export.build() == {}


def test_batch_daily_has_year_month_and_iso_dates():
    df = pd.DataFrame({"flight_date": ["2024-03-05", "2023-12-31"], "flights": [3, 2]})
    out = export.batch_daily(df)
    assert out["flight_date"].tolist() == [dt.date(2023, 12, 31), dt.date(2024, 3, 5)]
    assert out[["year", "month"]].values.tolist() == [[2023, 12], [2024, 3]]


def test_batch_route_gets_a_label_and_counts():
    df = pd.DataFrame({"origin": ["ATL", "DFW"], "dest": ["CHO", "SLC"], "flights": [1000, 4000],
                       "cancel_rate": ["0.01", "0.02"], "dep_delay15_rate": [0.2, 0.5],
                       "avg_dep_delay_minutes": [5.0, 9.0]})
    out = export.batch_route(df)
    assert out["route"].tolist() == ["DFW → SLC", "ATL → CHO"]
    assert out["cancelled_flights"].tolist() == [80, 10]
    assert out["delayed_flights"].tolist() == [2000, 200]
    assert out["cancel_rate"].dtype == float


def test_batch_route_keeps_missing_rates_empty():
    df = pd.DataFrame({"origin": ["ATL"], "dest": ["CHO"], "flights": [10], "cancel_rate": ["0.1"],
                       "dep_delay15_rate": [float("nan")], "avg_dep_delay_minutes": [float("nan")]})
    out = export.batch_route(df)
    assert out["cancelled_flights"].tolist() == [1]
    assert out["delayed_flights"].isna().tolist() == [True]


def test_stream_windows_drop_the_marker_and_keep_the_latest_batch():
    start = pd.Timestamp("2024-07-15 09:00:00")
    df = pd.DataFrame({
        "window_start": [start, start, start, start],
        "window_end": [start + pd.Timedelta(hours=1)] * 4,
        "origin": ["ATL", "ATL", "JFK", export.MARKER_ORIGIN],
        "flights": [1, 5, 2, 1],
        "batch_id": pd.Categorical(["1", "2", "2", "2"]),
    })
    out = export.stream_windows(df)
    assert out["origin"].tolist() == ["ATL", "JFK"]
    assert out["flights"].tolist() == [5, 2]
    assert out["window_date"].tolist() == [dt.date(2024, 7, 15)] * 2
    assert out["window_hour"].tolist() == [9, 9]


def test_csv_files_are_written(analytics, tmp_path):
    tables = export.build(analytics=str(analytics))
    out = tmp_path / "out"
    export.write_csv(tables, str(out))
    text = (out / "delays_by_year.csv").read_text(encoding="utf-8")
    assert text.splitlines()[0] == "year,total_flights,delay_rate_15min,cancellation_rate"
    assert "0.165" in text


def test_anomaly_dates_are_dates():
    events = pd.DataFrame({"start": ["2020-03-18"], "end": ["2020-05-11"], "peak_date": ["2020-03-30"],
                           "peak_cancel_rate": [0.53]})
    out = export.anomaly_events(events)
    assert out["peak_date"].tolist() == [dt.date(2020, 3, 30)]
