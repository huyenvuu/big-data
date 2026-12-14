"""What the streaming job sends to Elasticsearch, without an Elasticsearch: the writer is replaced by a recorder."""

import datetime as dt

import pytest

from streaming import es_sink, window_stats
from streaming.replay import MARKER

WINDOW = "window_start timestamp, window_end timestamp, origin string, flights long, delayed15 long, departures long, " \
         "delay15_rate double, cancel_rate double"
ADDRESS = "localhost:9200"


@pytest.fixture
def sent(monkeypatch):
    """(index, rows, address) for every call of to_elasticsearch."""
    calls = []
    monkeypatch.setattr(window_stats, "to_elasticsearch",
                        lambda rows, index, address: calls.append((index, rows.count(), address)))
    return calls


def windows(spark, count, origin="ATL"):
    start = dt.datetime(2024, 7, 19, 8)
    rows = [(start + dt.timedelta(hours=i), start + dt.timedelta(hours=i + 1), origin, 12, 12, 12, 1.0, 0.0)
            for i in range(count)]
    return spark.createDataFrame(rows, WINDOW)


def baseline(spark):
    return spark.createDataFrame(
        [("ATL", 0.2, 0.01)], "origin string, usual_delay15_rate double, usual_cancel_rate double")


def test_each_batch_goes_to_the_index_of_its_query(spark, tmp_path, sent):
    window_stats.batch_writer(str(tmp_path), "airport_windows", elasticsearch=ADDRESS)(windows(spark, 3), 0)
    assert sent == [("aero-airport-windows", 3, ADDRESS)]


def test_airline_windows_have_their_own_index(spark, tmp_path, sent):
    rows = windows(spark, 2).withColumnRenamed("origin", "airline")
    window_stats.batch_writer(str(tmp_path), "airline_windows", elasticsearch=ADDRESS)(rows, 0)
    assert sent == [("aero-airline-windows", 2, ADDRESS)]


def test_without_the_option_nothing_is_sent(spark, tmp_path, sent):
    window_stats.batch_writer(str(tmp_path), "airport_windows")(windows(spark, 3), 0)
    assert sent == []
    assert (tmp_path / "airport_windows" / "batch_id=00000000").is_dir()  # the files are written either way


def test_an_empty_batch_writes_nothing(spark, tmp_path, sent):
    window_stats.batch_writer(str(tmp_path), "airport_windows", elasticsearch=ADDRESS)(windows(spark, 0), 1)
    assert sent == []


def test_the_end_marker_is_not_indexed(spark, tmp_path, sent):
    rows = windows(spark, 2).union(windows(spark, 1, origin=MARKER))
    window_stats.batch_writer(str(tmp_path), "airport_windows", elasticsearch=ADDRESS)(rows, 0)
    assert sent == [("aero-airport-windows", 2, ADDRESS)]
    assert spark.read.parquet(str(tmp_path / "airport_windows")).count() == 3  # the files keep it, verify needs it


def test_alerts_go_to_their_own_index(spark, tmp_path, sent, monkeypatch):
    monkeypatch.setattr(window_stats, "alerts", lambda rows, usual: rows.limit(1))
    window_stats.batch_writer(str(tmp_path), "airport_windows", baseline(spark), elasticsearch=ADDRESS)(
        windows(spark, 3), 2)
    assert sent == [("aero-airport-windows", 3, ADDRESS), ("aero-alerts", 1, ADDRESS)]


def test_cassandra_and_elasticsearch_together(spark, tmp_path, sent, monkeypatch):
    stored = []
    monkeypatch.setattr(window_stats, "to_cassandra", lambda rows, table: stored.append(table))
    window_stats.batch_writer(str(tmp_path), "airport_windows", cassandra=True, elasticsearch=ADDRESS)(
        windows(spark, 1), 0)
    assert stored == ["airport_windows"] and sent == [("aero-airport-windows", 1, ADDRESS)]


def test_a_document_keeps_its_id_when_written_again(spark):
    first = es_sink.with_doc_id(windows(spark, 2), "aero-airport-windows").select("doc_id").collect()
    again = es_sink.with_doc_id(windows(spark, 2), "aero-airport-windows").select("doc_id").collect()
    assert first == again
    assert first[0]["doc_id"] == "ATL|2024-07-19 08:00:00"
    assert len({r["doc_id"] for r in first}) == 2


def test_prediction_ids_follow_the_contract(spark):
    rows = spark.createDataFrame([(dt.date(2024, 7, 19), "DL123", "ATL")], "flight_date date, flight string, origin string")
    assert es_sink.with_doc_id(rows, "aero-delay-predictions").first()["doc_id"] == "2024-07-19|DL123|ATL"


def test_connector_settings():
    assert es_sink.options("elasticsearch.aero.svc.cluster.local:9200")["es.nodes"] == "elasticsearch.aero.svc.cluster.local"
    assert es_sink.options("localhost") == {"es.nodes": "localhost", "es.port": "9200", "es.nodes.wan.only": "true"}


def test_decimals_are_written_as_doubles(spark):
    rows = spark.sql("SELECT 'ATL' AS origin, 0.125BD AS usual_cancel_rate, 3L AS flights")
    assert es_sink.without_decimals(rows).dtypes == [
        ("origin", "string"), ("usual_cancel_rate", "double"), ("flights", "bigint")]
