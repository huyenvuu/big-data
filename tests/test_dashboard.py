"""The Streamlit dashboard, run headless over small result folders."""

import datetime as dt
import json
import os
import time

import pandas as pd
import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

from ml import portable  # noqa: E402

APP = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "dashboard", "app.py")


@pytest.fixture
def folders(tmp_path, monkeypatch):
    """Empty result folders, the dashboard reads them through these variables."""
    for variable, name in (("AERO_SERVING", "serving"), ("AERO_ANALYTICS", "analytics"), ("AERO_ANOMALY", "anomaly"),
                           ("AERO_MODEL", "model"), ("AERO_STREAM", "stream")):
        (tmp_path / name).mkdir()
        monkeypatch.setenv(variable, str(tmp_path / name))
    monkeypatch.delenv("AERO_CASSANDRA", raising=False)
    return tmp_path


def exported_model(folder):
    """A small portable/ folder in the format of ml/portable.py: two airlines, two routes."""
    root = folder / "model" / "portable"
    (root / "history").mkdir(parents=True)
    spec = {
        "model": "Logistic regression", "version": "test-1", "threshold": 0.2, "intercept": -1.5,
        "history_years": [2021, 2023], "overall_rate": 0.2,
        "categorical": {"Month": {"7": 0.1}, "DayOfWeek": {"5": 0.05}, "dep_hour": {"18": 0.4}, "arr_hour": {}},
        "numeric": {"Distance": {"coef": 0.05, "scale": 500.0}, "route_rate": {"coef": 0.3, "scale": 0.1}},
    }
    (root / "model.json").write_text(json.dumps(spec), encoding="utf-8")
    groups = {
        "airline_rate": [("DL", 0.15), ("NK", 0.3)],
        "origin_rate": [("ATL", 0.2), ("JFK", 0.25)],
        "dest_rate": [("ATL", 0.2), ("JFK", 0.25)],
        "origin_hour_rate": [("ATL", "8", 0.1), ("ATL", "18", 0.35)],
        "dest_hour_rate": [("JFK", "10", 0.2)],
        "route_rate": [("ATL", "JFK", 0.22), ("JFK", "ATL", 0.3)],
        "airline_origin_rate": [("DL", "ATL", 0.16)],
        "flight_rate": [("DL", "1", "ATL", "JFK", 0.18)],
    }
    for name, rows in groups.items():
        pd.DataFrame(rows, columns=portable.HISTORY_KEYS[name] + ["rate"]).to_csv(root / "history" / f"{name}.csv", index=False)
    pd.DataFrame([("ATL", "JFK", 760.0, 135.0), ("JFK", "ATL", 760.0, 150.0)],
                 columns=["Origin", "Dest", "Distance", "CRSElapsedTime"]).to_csv(root / "routes.csv", index=False)
    pd.DataFrame([("ATL", 8, 60.0), ("ATL", 18, 80.0)], columns=["Origin", "dep_hour", "departures"]).to_csv(
        root / "origin_hour.csv", index=False)
    pd.DataFrame([("JFK", 10, 40.0)], columns=["Dest", "arr_hour", "arrivals"]).to_csv(root / "dest_hour.csv", index=False)
    return root


def scored(folder, flights, arrival=None):
    """ml.score_stream output: one micro-batch folder of predictions."""
    batch = folder / "stream" / "predictions" / "batch_id=00000000"
    batch.mkdir(parents=True)
    rows = []
    for i in range(flights):
        p = (i % 10) / 10 + 0.05
        rows.append({
            "flight_date": dt.date(2024, 7, 19), "flight": f"DL{i}", "airline": "DL",
            "origin": "ATL" if i % 2 else "JFK", "dest": "ORD",
            "scheduled_departure": pd.Timestamp("2024-07-19 08:00") + pd.Timedelta(minutes=i),
            "delay_probability": p, "predicted_delayed": int(p >= 0.2),
            "arrival_delay_minutes": None if arrival is None else arrival(i, p),
            "model": "Logistic regression", "model_version": "test-1", "scored_at": pd.Timestamp("2024-07-19 09:00"),
        })
    frame = pd.DataFrame(rows)
    frame["arrival_delay_minutes"] = frame["arrival_delay_minutes"].astype("Int64")
    frame.to_parquet(batch / "part-0.parquet", index=False)


def chart_titles(app):
    specs = [json.loads(chart.proto.spec) for chart in app.get("arrow_vega_lite_chart")]
    titles = [spec.get("title") for spec in specs]
    return [title["text"] if isinstance(title, dict) else title for title in titles]


def run():
    app = AppTest.from_file(APP, default_timeout=60)
    app.run()
    return app


def status(folder, *stages):
    now = int(time.time())
    lines = [json.dumps({"stage": stage, "time": now - 100 + 10 * i}) for i, stage in enumerate(stages)]
    (folder / "stream" / "status.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")


def texts(elements):
    return " ".join(e.value for e in elements)


def test_runs_with_no_results_at_all(folders):
    app = run()
    assert not app.exception
    assert len(app.tabs) == 6
    assert "No streaming results yet" in texts(app.info)


def test_a_run_that_finished_and_matches_the_batch_layer(folders):
    status(folders, "topic", "replay", "stream", "verify", "done")
    checked = {"windows": 22230, "windows_that_differ": 0, "airline_windows": {"windows": 2555, "windows_that_differ": 0}}
    (folders / "stream" / "verification.json").write_text(json.dumps(checked), encoding="utf-8")
    app = run()
    assert not app.exception
    assert "22,230 airport windows" in texts(app.success)
    assert not app.error


def test_a_difference_from_the_batch_layer_is_an_error(folders):
    status(folders, "topic", "replay", "stream", "verify", "done")
    checked = {"windows": 10, "windows_that_differ": 2, "airline_windows": {"windows": 5, "windows_that_differ": 0}}
    (folders / "stream" / "verification.json").write_text(json.dumps(checked), encoding="utf-8")
    app = run()
    assert "2 of 10 airport windows" in texts(app.error)


def test_a_failed_run_says_so(folders):
    status(folders, "topic", "replay", "failed")
    app = run()
    assert "stopped before it finished" in texts(app.error)


def test_faults_injected_on_purpose_are_reported(folders):
    status(folders, "topic", "replay", "broker_killed", "stream", "executor_deleted", "verify", "done")
    notes = texts(run().info)
    assert "Kafka broker was killed on purpose" in notes
    assert "executor was deleted on purpose" in notes


def test_progress_follows_the_messages_the_job_has_read(folders):
    status(folders, "topic", "replay", "stream")
    (folders / "stream" / "replay.json").write_text(json.dumps({"messages": 99, "sent": 99, "flights": 90}), encoding="utf-8")
    rows = [{"query": "airport_windows", "input_rows": 30}, {"query": "airline_windows", "input_rows": 25}]
    (folders / "stream" / "progress.jsonl").write_text("\n".join(map(json.dumps, rows)) + "\n", encoding="utf-8")
    bar = [e for e in run().get("progress")]
    assert bar and "25 of 100 messages" in bar[-1].proto.text  # the slower query sets the pace


def test_without_an_exported_model_the_form_says_how_to_get_one(folders):
    app = run()
    assert not app.exception
    assert "No exported model yet" in texts(app.info)
    assert "No scored flights yet" in texts(app.info)


def test_the_form_shows_the_probability_of_the_exported_model(folders):
    folder = exported_model(folders)
    app = run()
    app.selectbox(key="predict_airline").set_value("DL")
    app.selectbox(key="predict_origin").set_value("ATL").run()
    app.selectbox(key="predict_dest").set_value("JFK")
    app.date_input(key="predict_date").set_value(dt.date(2024, 7, 19))
    app.time_input(key="predict_departure").set_value(dt.time(18, 0))
    app.time_input(key="predict_arrival").set_value(dt.time(20, 15)).run()
    assert not app.exception
    expected = portable.load(str(folder)).predict("DL", "1", "ATL", "JFK", dt.date(2024, 7, 19), 1800, 2015)
    chance = next(m for m in app.metric if m.label == "Chance of arriving 15+ min late")
    assert chance.value == f"{100 * expected['probability']:.1f}%"
    assert expected["delayed"] and "Flagged" in texts(app.warning)


def test_only_routes_from_the_chosen_airport_can_be_picked(folders):
    exported_model(folders)
    app = run()
    app.selectbox(key="predict_origin").set_value("JFK").run()
    assert app.selectbox(key="predict_dest").options == ["ATL"]


def test_scored_flights_are_listed_riskiest_first(folders):
    scored(folders, 40)
    app = run()
    assert not app.exception
    flights = next(m for m in app.metric if m.label == "Flights scored")
    assert flights.value == "40"
    table = next(d.value for d in app.dataframe if "flagged" in d.value.columns)
    assert list(table["percent"]) == sorted(table["percent"], reverse=True)
    assert "Predictions against what happened" not in " ".join(m.value for m in app.markdown)


def test_a_flight_scored_twice_counts_once(folders):
    scored(folders, 40)
    again = folders / "stream" / "predictions" / "batch_id=00000001"
    again.mkdir()
    pd.read_parquet(folders / "stream" / "predictions" / "batch_id=00000000").head(5).assign(
        scored_at=pd.Timestamp("2024-07-19 10:00")).to_parquet(again / "part-0.parquet", index=False)
    flights = next(m for m in run().metric if m.label == "Flights scored")
    assert flights.value == "40"


def test_known_arrivals_are_compared_with_the_predictions(folders):
    # Probabilities are 0.05, 0.15, ..., 0.95; flagged from 0.2 (8 groups), late from 0.35 (7 of them)
    scored(folders, 100, arrival=lambda i, p: 30 if p >= 0.3 else 0)
    app = run()
    assert not app.exception
    late = next(m for m in app.metric if m.label == "Late among flagged flights")
    caught = next(m for m in app.metric if m.label == "Late flights that were flagged")
    assert late.value == "87.5%"
    assert caught.value == "100.0%"


def test_scored_flights_are_charted_by_probability(folders):
    scored(folders, 40)
    app = run()
    assert not app.exception
    assert "All airports: flights by predicted probability" in chart_titles(app)
