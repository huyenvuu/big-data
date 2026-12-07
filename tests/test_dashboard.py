"""The Streamlit dashboard, run headless over small result folders."""

import json
import os
import time

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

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
    assert len(app.tabs) == 5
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
    warnings = texts(run().warning)
    assert "Kafka broker was killed on purpose" in warnings
    assert "executor was deleted on purpose" in warnings


def test_progress_follows_the_messages_the_job_has_read(folders):
    status(folders, "topic", "replay", "stream")
    (folders / "stream" / "replay.json").write_text(json.dumps({"messages": 99, "sent": 99, "flights": 90}), encoding="utf-8")
    rows = [{"query": "airport_windows", "input_rows": 30}, {"query": "airline_windows", "input_rows": 25}]
    (folders / "stream" / "progress.jsonl").write_text("\n".join(map(json.dumps, rows)) + "\n", encoding="utf-8")
    bar = [e for e in run().get("progress")]
    assert bar and "25 of 100 messages" in bar[-1].proto.text  # the slower query sets the pace
