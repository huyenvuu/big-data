import datetime as dt
import json
from unittest import mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from google.cloud import bigquery

from batch import ingest_history, load_to_bigquery


def expo_table():
    """Two rows in the shape of the Data Expo 2009 files."""
    columns = {}
    original = {v: k for k, v in ingest_history.EXPO_RENAMES.items()}
    for field in ingest_history.SCHEMA:
        if field.name in ingest_history.EXPO_MISSING:
            continue
        columns[original.get(field.name, field.name)] = pa.array([None, None], field.type)
    columns.update({
        "Year": pa.array([1995, 1995], pa.int32()),
        "Month": pa.array([5, 5], pa.int32()),
        "DayofMonth": pa.array([1, 2], pa.int32()),
        "DayOfWeek": pa.array([1, 2], pa.int32()),
        "FlightNum": pa.array(["12", "13"]),
        "DepDelay": pa.array([14.0, 15.0]),
    })
    return pa.table(columns)


def test_data_expo_rows_get_the_flights_raw_columns():
    table = ingest_history.expo_to_flights(expo_table())
    assert table.schema == ingest_history.SCHEMA
    assert table["FlightDate"].to_pylist() == [dt.date(1995, 5, 1), dt.date(1995, 5, 2)]
    # 15 minutes or more counts as delayed; an unknown delay stays unknown
    assert table["DepDel15"].to_pylist() == [0.0, 1.0]
    assert table["ArrDel15"].to_pylist() == [None, None]


def test_upload_types_match_bigquery():
    data = load_to_bigquery.prepare(ingest_history.expo_to_flights(expo_table()))
    assert data["Quarter"].to_pylist() == [2, 2]
    assert data.schema.field("Flight_Number_Reporting_Airline").type == pa.int64()
    assert not data.schema.field("FlightDate").nullable


def test_master_months_reads_the_manifest(tmp_path):
    (tmp_path / "manifest").mkdir()
    for month, rows in ((1, 10), (2, 20)):
        entry = {"year": 2024, "month": month, "rows": rows, "source": "x"}
        (tmp_path / "manifest" / f"2024_{month:02d}.json").write_text(json.dumps(entry))
    assert load_to_bigquery.master_months(str(tmp_path)) == {(2024, 1): 10, (2024, 2): 20}
    assert load_to_bigquery.master_months(str(tmp_path), start=(2024, 2)) == {(2024, 2): 20}


def test_months_already_ingested_are_not_fetched_again(tmp_path, monkeypatch):
    table = ingest_history.expo_to_flights(expo_table())
    ingest_history._write_month(str(tmp_path), 1995, 5, table, "test")
    assert pq.read_table(ingest_history.parquet_path(str(tmp_path), 1995, 5)).num_rows == 2
    monkeypatch.setattr(ingest_history, "ingest_bts_month", lambda *a: (_ for _ in ()).throw(AssertionError))
    assert ingest_history.ingest(str(tmp_path), (1995, 5), (1995, 5)) == ([], [])


def flights_raw_schema():
    from setup.setup_bigquery import BigQuerySetup

    return BigQuerySetup.get_flights_raw_schema(None)  # needs no client


def test_the_upload_has_every_column_of_flights_raw():
    schema = flights_raw_schema()
    data = load_to_bigquery.complete(load_to_bigquery.prepare(ingest_history.expo_to_flights(expo_table())), schema)
    assert sorted(data.column_names) == sorted(field.name for field in schema)
    assert data["OriginAirportID"].null_count == data.num_rows


def test_a_month_replaces_its_own_partition(tmp_path):
    ingest_history._write_month(str(tmp_path), 1995, 5, ingest_history.expo_to_flights(expo_table()), "test")
    client = mock.Mock()
    table = mock.Mock(project="p", dataset_id="d", table_id="flights_raw", schema=flights_raw_schema())
    load_to_bigquery.load_month(client, table, str(tmp_path), 1995, 5)

    buffer, destination = client.load_table_from_file.call_args.args
    config = client.load_table_from_file.call_args.kwargs["job_config"]
    assert destination == "p.d.flights_raw$199505"
    assert config.write_disposition == bigquery.WriteDisposition.WRITE_TRUNCATE
    buffer.seek(0)
    assert pq.read_table(buffer).num_rows == 2


def test_only_a_table_partitioned_by_month_is_loaded():
    client = mock.Mock()
    for partitioning in (None, bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="FlightDate")):
        client.get_table.return_value = mock.Mock(time_partitioning=partitioning)
        with pytest.raises(SystemExit):
            load_to_bigquery.check_table(client, "p.d.flights_raw")
    monthly = bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.MONTH, field="FlightDate")
    client.get_table.return_value = mock.Mock(time_partitioning=monthly)
    assert load_to_bigquery.check_table(client, "p.d.flights_raw") is client.get_table.return_value


def test_latest_is_the_newest_month_bts_may_have_published():
    # BTS publishes month M late in month M+2 (2026-09 on 2026-11-19, 2026-08 on 2026-10-26)
    import datetime as dt

    assert ingest_history.parse_month("latest", today=dt.date(2026, 12, 28)) == (2026, 10)
    assert ingest_history.parse_month("latest", today=dt.date(2026, 2, 1)) == (2025, 12)
    assert ingest_history.parse_month("2026-07") == (2026, 7)
