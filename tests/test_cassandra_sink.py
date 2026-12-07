"""What the streaming job sends to Cassandra, without a Cassandra: the writer is replaced by a recorder."""

import datetime as dt

import pytest

from streaming import window_stats

WINDOW = "window_start timestamp, window_end timestamp, origin string, flights long, delayed15 long, departures long, " \
         "delay15_rate double, cancel_rate double"


@pytest.fixture
def sent(monkeypatch):
    """(table, rows) for every call of to_cassandra."""
    calls = []
    monkeypatch.setattr(window_stats, "to_cassandra", lambda rows, table: calls.append((table, rows.count())))
    return calls


def windows(spark, count):
    start = dt.datetime(2024, 7, 19, 8)
    rows = [(start, start + dt.timedelta(hours=1), "ATL", 12, 12, 12, 1.0, 0.0)] * count
    return spark.createDataFrame(rows, WINDOW)


def baseline(spark):
    return spark.createDataFrame(
        [("ATL", 0.2, 0.01)], "origin string, usual_delay15_rate double, usual_cancel_rate double")


def test_each_batch_goes_to_the_table_of_its_query(spark, tmp_path, sent):
    window_stats.batch_writer(str(tmp_path), "airport_windows", cassandra=True)(windows(spark, 3), 0)
    assert sent == [("airport_windows", 3)]


def test_without_the_option_nothing_is_sent(spark, tmp_path, sent):
    window_stats.batch_writer(str(tmp_path), "airport_windows")(windows(spark, 3), 0)
    assert sent == []
    assert (tmp_path / "airport_windows" / "batch_id=00000000").is_dir()  # the files are written either way


def test_an_empty_batch_writes_nothing(spark, tmp_path, sent):
    window_stats.batch_writer(str(tmp_path), "airport_windows", cassandra=True)(windows(spark, 0), 1)
    assert sent == []
    assert not (tmp_path / "airport_windows").exists()


def test_alerts_go_to_their_own_table(spark, tmp_path, sent, monkeypatch):
    # alerts() is tested on its own; here only the routing matters
    monkeypatch.setattr(window_stats, "alerts", lambda rows, usual: rows.limit(1))
    window_stats.batch_writer(str(tmp_path), "airport_windows", baseline(spark), cassandra=True)(windows(spark, 3), 2)
    assert sent == [("airport_windows", 3), ("alerts", 1)]
    assert (tmp_path / "alerts" / "batch_id=00000002").is_dir()


def test_no_alert_means_no_alert_write(spark, tmp_path, sent, monkeypatch):
    monkeypatch.setattr(window_stats, "alerts", lambda rows, usual: rows.limit(0))
    window_stats.batch_writer(str(tmp_path), "airport_windows", baseline(spark), cassandra=True)(windows(spark, 3), 3)
    assert sent == [("airport_windows", 3)]
    assert not (tmp_path / "alerts").exists()
