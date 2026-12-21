"""The Streamlit dashboard, run headless over small result folders."""

import datetime as dt
import importlib.util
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
                           ("AERO_MODEL", "model"), ("AERO_STREAM", "stream"), ("AERO_SHARED", "shared")):
        (tmp_path / name).mkdir()
        monkeypatch.setenv(variable, str(tmp_path / name))
    monkeypatch.delenv("AERO_CASSANDRA", raising=False)
    monkeypatch.delenv("AERO_KIBANA_URL", raising=False)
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


def arrived(folder, flights, arrival):
    """ml.score_stream output: the arrival delays it learned after scoring, from the landed messages."""
    batch = folder / "stream" / "outcomes" / "batch_id=00000001"
    batch.mkdir(parents=True)
    frame = pd.DataFrame([{
        "flight_date": dt.date(2024, 7, 19), "flight": f"DL{i}", "origin": "ATL" if i % 2 else "JFK",
        "arrival_delay_minutes": arrival(i, (i % 10) / 10 + 0.05),
    } for i in range(flights)])
    frame["arrival_delay_minutes"] = frame["arrival_delay_minutes"].astype("int32")
    frame.to_parquet(batch / "part-0.parquet", index=False)


def live_flights(folder, flights):
    """The serving views the Live tab reads: batch_daily and serving_live_flights."""
    serving = folder / "serving"
    days = pd.DataFrame({
        "flight_date": pd.date_range("2024-07-01", "2024-07-31").date, "flights": 1000, "cancelled": 10, "diverted": 2,
        "departures": 990, "dep_delayed15": 200, "avg_dep_delay_minutes": 12.0, "cancelled_carrier": 4,
        "cancelled_weather": 3, "cancelled_nas": 2, "cancelled_security": 1,
    })
    days.to_parquet(serving / "batch_daily", index=False)
    rows = [{
        "flight_date": dt.date(2024, 8, 2), "flight_status": "cancelled" if i % 10 == 0 else "landed",
        "airline_iata": "DL" if i % 2 else "AA", "flight_iata": f"DL{i}", "origin": "ATL", "dest": "JFK",
        "scheduled_departure": "2024-08-02T08:00:00+00:00", "departure_delay_minutes": None if i % 10 == 0 else (i % 4) * 10,
        "arrival_delay_minutes": None, "departed": 0 if i % 10 == 0 else 1, "route_flights": 5000,
        "route_dep_delay15_rate": 0.2, "route_cancel_rate": 0.02, "route_avg_dep_delay_minutes": 11.0,
        "minutes_above_route_average": 0.0, "ingested_at": pd.Timestamp("2024-08-02 09:00"),
    } for i in range(flights)]
    pd.DataFrame(rows).to_parquet(serving / "serving_live_flights", index=False)


def stream_windows(folder):
    """streaming.window_stats output: one micro-batch of airport and airline windows, and its progress."""
    start = pd.Timestamp("2024-07-19 08:00", tz="UTC")
    counts = {"window_start": start, "window_end": start + pd.Timedelta(hours=1), "flights": 12, "cancelled": 2,
              "departures": 10, "delayed15": 5, "delay15_rate": 0.5, "cancel_rate": 1 / 6}
    for name, key, value in (("airport_windows", "origin", "ATL"), ("airline_windows", "airline", "DL")):
        batch = folder / "stream" / name / "batch_id=00000000"
        batch.mkdir(parents=True)
        pd.DataFrame([{**counts, key: value}]).to_parquet(batch / "part-0.parquet", index=False)
    progress = {"query": "airport_windows", "input_rows": 12, "rows_per_second": 100.0, "state_rows": 3,
                "dropped_late": 0, "dropped_duplicates": 0}
    (folder / "stream" / "progress.jsonl").write_text(json.dumps(progress) + "\n", encoding="utf-8")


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
    assert len(app.tabs) == 7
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


def test_the_scoring_step_shows_only_in_a_run_that_scores(folders):
    status(folders, "topic", "replay", "stream", "score", "verify", "done")
    assert "Predict delays" in " ".join(m.value for m in run().markdown)
    status(folders, "topic", "replay", "stream", "verify", "done")
    assert "Predict delays" not in " ".join(m.value for m in run().markdown)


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
    assert expected["delayed"] and "Likely late" in texts(app.warning)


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
    assert "Prediction vs reality" not in " ".join(m.value for m in app.markdown)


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
    late = next(m for m in app.metric if m.label == "Predicted late that were late")
    caught = next(m for m in app.metric if m.label == "Late flights caught")
    assert late.value == "87.5%"
    assert caught.value == "100.0%"


def test_arrivals_learned_after_scoring_are_compared_too(folders):
    # Scored at departure, with no arrival delay; the landed messages bring it later
    scored(folders, 100)
    arrived(folders, 100, lambda i, p: 30 if p >= 0.3 else 0)
    app = run()
    assert not app.exception
    late = next(m for m in app.metric if m.label == "Predicted late that were late")
    caught = next(m for m in app.metric if m.label == "Late flights caught")
    assert late.value == "87.5%"
    assert caught.value == "100.0%"


def test_the_kibana_link_is_shown_when_configured(folders, monkeypatch):
    monkeypatch.setenv("AERO_KIBANA_URL", "http://kibana.example:5601")
    app = run()
    assert "http://kibana.example:5601" in " ".join(m.value for m in app.markdown)


def test_no_kibana_link_without_the_setting(folders):
    assert "Kibana" not in " ".join(m.value for m in run().markdown)


def test_the_speed_layer_is_compared_with_the_usual_rate_of_its_routes(folders):
    live_flights(folders, 60)
    app = run()
    assert not app.exception
    assert "Orange: live flights" in texts(app.caption)
    app.radio(key="compare_by").set_value("Airline").run()
    assert not app.exception
    assert "airlines with 30+ flights" in texts(app.caption)


def test_too_few_live_flights_are_not_compared(folders):
    live_flights(folders, 10)
    app = run()
    assert not app.exception
    assert "Not enough flights per airport yet" in texts(app.caption)


def test_the_stream_tab_charts_flights_per_hour_and_airlines(folders):
    stream_windows(folders)
    app = run()
    assert not app.exception
    titles = chart_titles(app)
    assert "ATL: flights per hour" in titles
    assert "Flights leaving 15+ min late, 15 busiest airlines (%)" in titles


def test_scored_flights_are_charted_by_probability(folders):
    scored(folders, 40)
    app = run()
    assert not app.exception
    assert "All airports: flights by predicted chance (Logistic regression)" in chart_titles(app)


def test_the_two_models_are_compared_when_both_scored_the_stream(folders):
    # The same-day probability follows what happened, the schedule one runs against it
    scored(folders, 100, arrival=lambda i, p: 30 if p >= 0.5 else 0)
    path = folders / "stream" / "predictions" / "batch_id=00000000" / "part-0.parquet"
    frame = pd.read_parquet(path)
    frame["schedule_probability"] = 1 - frame["delay_probability"]
    frame["schedule_flagged"] = (frame["schedule_probability"] >= 0.2).astype(int)
    frame.to_parquet(path, index=False)
    app = run()
    assert not app.exception
    table = next(d.value for d in app.dataframe if "auc" in d.value.columns)
    assert list(table["auc"]) == [0.0, 1.0]


def test_the_same_day_model_is_listed_next_to_the_schedule_one(folders):
    columns = "model,split,roc_auc,pr_auc,brier,top10pct_delay_rate"
    model = folders / "model"
    (model / "same_day").mkdir()
    (model / "metrics.csv").write_text(f"{columns},log_loss,top10pct_lift,delay_rate\n"
                                       "Logistic regression,test 2024,0.649,0.31,0.16,0.37,0.5,1.8,0.2\n"
                                       "History of airport and hour only,test 2024,0.628,0.29,0.16,0.32,0.5,1.5,0.2\n",
                                       encoding="utf-8")
    (model / "run_info.json").write_text(json.dumps({
        "best_model": "Logistic regression", "train_years": [2021, 2022], "train_rows": 1000, "validation_year": 2023,
        "test_year": 2024, "threshold": 0.2}), encoding="utf-8")
    (model / "thresholds_test.csv").write_text("threshold,flagged_share,precision,recall,f1\n0.2,0.5,0.3,0.7,0.4\n",
                                               encoding="utf-8")
    (model / "calibration_test.csv").write_text("bin,flights,predicted,observed\n1,900,0.1,0.1\n4,900,0.2,0.2\n",
                                                encoding="utf-8")
    (model / "feature_importance.csv").write_text("feature,importance\nMonth,1.0\n", encoding="utf-8")
    (model / "same_day" / "metrics.csv").write_text(f"{columns}\nLightGBM with the day so far,test 2024,0.789,0.6,0.12,0.72\n",
                                                    encoding="utf-8")
    (model / "same_day" / "feature_importance.csv").write_text(
        "feature,importance\ninbound_dep_delay,1.0\n", encoding="utf-8")
    (model / "same_day" / "meta.json").write_text(json.dumps({
        "model": "LightGBM with the day so far", "horizon_minutes": 120, "lookback_minutes": 180,
        "threshold": 0.27}), encoding="utf-8")
    app = run()
    assert not app.exception
    table = next(d.value for d in app.dataframe if "used_for" in d.value.columns)
    assert list(table["model"]) == ["Logistic regression", "LightGBM"]
    assert list(table["roc_auc"]) == [0.649, 0.789]
    assert "2 hours before departure" in list(table["when"])
    assert list(table["late_from"]) == [20, 27]


def test_ten_random_flights_are_checked_against_what_happened(folders):
    # Late exactly when the probability is at least 0.45, so some flagged flights (from 0.2) are wrong
    scored(folders, 100, arrival=lambda i, p: 30 if p >= 0.45 else 0)

    def sample(app):
        return next(d.value for d in app.dataframe if "reality" in d.value.columns)

    app = run()
    assert not app.exception
    first = sample(app)
    assert len(first) == 10
    for said, happened in zip(first["Logistic regression"], first["reality"]):
        assert said.startswith("✅") == (("late (" in said) == happened.startswith("late"))
    assert "Right on all 100 flights: Logistic regression 80%" in texts(app.caption)
    app.button(key="sample_again").click().run()
    assert list(sample(app)["flight"]) != list(first["flight"])


def test_airport_status_leaves_notices_for_some_aircraft_aside(folders):
    (folders / "shared" / "faa").mkdir()
    now = dt.datetime.now(dt.timezone.utc).isoformat()
    item = {"detail": "", "reason": "", "until": "", "faa_text": "!LAX AD AP CLSD TO NON SKED"}
    (folders / "shared" / "faa" / "status.json").write_text(json.dumps({
        "update_time": now, "polled_at": now, "missing": 0, "items": [
            {**item, "airport": "LGA", "problem": "Departure delays", "airlines": True},
            {**item, "airport": "LAX", "problem": "Closed to some aircraft", "airlines": False}]}), encoding="utf-8")
    app = run()
    assert not app.exception
    counts = {m.label: m.value for m in app.metric}
    assert (counts["Airports with delays"], counts["Airport closures"]) == ("1", "0")
    assert list(next(d.value for d in app.dataframe if "problem" in d.value.columns)["airport"]) == ["LGA"]


def test_the_system_tab_says_what_has_run_and_whether_it_agrees(folders):
    groups = {"windows": 10, "windows_that_differ": 0}
    (folders / "stream" / "verification.json").write_text(json.dumps({
        **groups, "airline_windows": groups,
        "elasticsearch": {"airport_windows": {"windows": 10, "windows_that_differ": 3}, "airline_windows": groups}}),
        encoding="utf-8")
    app = run()
    assert not app.exception
    parts = next(d.value for d in app.dataframe if "part" in d.value.columns).set_index("part")
    assert parts.loc["Stream equals batch", "state"] == "✅ ok"
    assert parts.loc["Elasticsearch equals batch", "state"] == "❌ differs"
    assert parts.loc["Elasticsearch equals batch", "result"] == "3 of 20 results differ"
    assert parts.loc["Replay into Kafka", "state"] == "⚪ not run"


def test_the_cap_results_tell_old_values_from_refusals(folders):
    charts = [json.loads(c.proto.spec) for c in run().get("arrow_vega_lite_chart")]
    titles = [c.get("title") for c in charts]
    assert "Writing" in titles and "Reading" in titles

    spec = importlib.util.spec_from_file_location("aero_dashboard", APP)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    rows = module.cap_results().set_index(["situation", "kind", "level"])["got"]
    assert rows["2. node3 cut off: node3", "read", "ONE"] == "Old value"
    assert rows["2. node3 cut off: node3", "read", "QUORUM"] == "Refused"
    assert rows["2. node3 cut off: node1", "read", "QUORUM"] == "Answered"
    assert rows["5. everyone back: node2", "read", "QUORUM"] == "Old value"  # the write at ONE is not seen
    assert rows["5. everyone back: node2", "read", "ALL"] == "Answered"
