"""The monthly endpoint with Google Cloud and BTS replaced by stand-ins."""

import datetime as dt
import types
import zipfile
from unittest import mock

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from google.cloud import bigquery

from app.api.v1.endpoints import us_bearu
from app.main import app

SCHEMA = [bigquery.SchemaField(name, "STRING") for name in ("Year", "Month", "FlightDate", "Origin")]
# A BTS pre-zipped file: quoted names, and a trailing comma that adds an unnamed column
PREZIP_HEADER = '"Year","Month","FlightDate","Origin",\n'


class Loader:
    """Stands in for us_bearu.Loader: flights_raw holds the months in .rows."""

    project_id, dataset_id, table_ref, bucket_name = "p", "d", "p.d.flights_raw", "b"

    def __init__(self, rows, fail=False, header=PREZIP_HEADER):
        self.rows, self.fail, self.header, self.loaded = rows, fail, header, []
        self.bq_client = mock.Mock()


@pytest.fixture
def run(monkeypatch):
    def run(loader, published=()):
        def download(year, month, folder):
            path = f"{folder}/{year}_{month:02d}.csv"
            with open(path, "w", encoding="latin-1") as f:
                f.write(loader.header + "2025,1,2025-01-01,JFK,\n")
            return path

        def load(ld, table, uri, year, month):
            if ld.fail:
                raise RuntimeError("load job failed")
            ld.loaded.append((year, month))
            return 1

        monkeypatch.setattr(us_bearu, "make_loader", lambda bucket=None: loader)
        monkeypatch.setattr(us_bearu, "monthly_table", lambda ld: types.SimpleNamespace(schema=SCHEMA))
        monkeypatch.setattr(us_bearu, "count_month_rows", lambda ld, y, m: ld.rows.get((y, m), 0))
        monkeypatch.setattr(us_bearu, "latest_loaded_month", lambda ld: max(ld.rows) if ld.rows else None)
        monkeypatch.setattr(us_bearu, "is_published", lambda y, m: (y, m) in published)
        monkeypatch.setattr(us_bearu, "download_month", download)
        monkeypatch.setattr(us_bearu, "upload_month", lambda ld, path, y, m: f"gs://b/{y}_{m:02d}.csv")
        monkeypatch.setattr(us_bearu, "load_partition", load)
        monkeypatch.setattr(us_bearu.serving_layer, "refresh", lambda *a: {"refreshed": True})
        return TestClient(app)

    return run


def test_a_loaded_month_is_not_appended_again(run):
    loader = Loader({(2024, 12): 100})
    response = run(loader).post("/api/v1/us_bearu/collect-data/2024/12")
    assert response.status_code == 200
    assert response.json()["status"] == "already_loaded"
    assert loader.loaded == []


def test_scheduled_run_loads_new_months_across_the_year_end(run):
    loader = Loader({(2024, 12): 100})
    response = run(loader, published=[(2025, 1), (2025, 2)]).post("/api/v1/us_bearu/collect-data/next")
    assert response.status_code == 200
    assert loader.loaded == [(2025, 1), (2025, 2)]
    assert response.json()["serving"] == {"refreshed": True}


def test_failed_load_is_reported(run):
    response = run(Loader({}, fail=True)).post("/api/v1/us_bearu/collect-data/2025/1")
    assert response.status_code == 502


def test_a_file_with_other_columns_is_not_loaded(run):
    # The columns of the BTS download form, which a load by position would put in the wrong place
    loader = Loader({}, header='"FL_DATE","YEAR","MONTH","ORIGIN",\n')
    response = run(loader).post("/api/v1/us_bearu/collect-data/2025/1")
    assert response.status_code == 502
    assert "column 1" in response.json()["detail"]
    assert loader.loaded == []


def test_loading_by_get_is_refused(run):
    assert run(Loader({})).get("/api/v1/us_bearu/collect-data/2025/1").status_code == 405


def test_month_13_is_refused(run):
    assert run(Loader({})).post("/api/v1/us_bearu/collect-data/2025/13").status_code == 422


def test_latest_loaded_month_reads_the_newest_date():
    loader = mock.Mock(table_ref="t")
    loader.bq_client.query.return_value.result.return_value = [{"latest": dt.date(2024, 12, 31)}]
    assert us_bearu.latest_loaded_month(loader) == (2024, 12)


def test_prezip_header_matches_the_table(tmp_path):
    path = tmp_path / "month.csv"
    path.write_text(PREZIP_HEADER + "2025,1,2025-01-01,JFK,\n", encoding="latin-1")
    assert us_bearu.csv_columns(str(path)) == ["Year", "Month", "FlightDate", "Origin"]
    us_bearu.check_columns(str(path), SCHEMA)


@pytest.mark.parametrize("header", ['"Year","Month","Origin",\n', '"Month","Year","FlightDate","Origin",\n'])
def test_missing_or_reordered_columns_are_refused(tmp_path, header):
    path = tmp_path / "month.csv"
    path.write_text(header, encoding="latin-1")
    with pytest.raises(HTTPException) as refused:
        us_bearu.check_columns(str(path), SCHEMA)
    assert refused.value.status_code == 502


def test_a_month_replaces_its_own_partition():
    loader = Loader({})
    job = loader.bq_client.load_table_from_uri.return_value
    job.errors, job.output_rows = None, 7
    rows = us_bearu.load_partition(loader, types.SimpleNamespace(schema=SCHEMA), "gs://b/2025_01.csv", 2025, 1)
    assert rows == 7
    uri, destination = loader.bq_client.load_table_from_uri.call_args.args
    config = loader.bq_client.load_table_from_uri.call_args.kwargs["job_config"]
    assert (uri, destination) == ("gs://b/2025_01.csv", "p.d.flights_raw$202501")
    assert config.write_disposition == bigquery.WriteDisposition.WRITE_TRUNCATE
    assert config.skip_leading_rows == 1


@pytest.mark.parametrize("partitioning", [
    None,
    bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="FlightDate"),
])
def test_a_table_not_partitioned_by_month_is_refused(partitioning):
    loader = Loader({})
    loader.bq_client.get_table.return_value = types.SimpleNamespace(time_partitioning=partitioning)
    with pytest.raises(HTTPException) as refused:
        us_bearu.monthly_table(loader)
    assert refused.value.status_code == 409


def test_a_table_partitioned_by_month_is_used():
    loader = Loader({})
    table = types.SimpleNamespace(
        time_partitioning=bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.MONTH, field="FlightDate")
    )
    loader.bq_client.get_table.return_value = table
    assert us_bearu.monthly_table(loader) is table


def test_download_month_extracts_the_csv(tmp_path, monkeypatch):
    def download(url, destination):
        assert url.endswith("_2025_1.zip")
        with zipfile.ZipFile(destination, "w") as z:
            z.writestr("readme.html", "<p>")
            z.writestr("On_Time_2025_1.csv", PREZIP_HEADER)
        return True

    monkeypatch.setattr(us_bearu, "_download", download)
    path = us_bearu.download_month(2025, 1, str(tmp_path))
    assert path.endswith("2025_01.csv")
    assert us_bearu.csv_columns(path) == ["Year", "Month", "FlightDate", "Origin"]


def test_download_month_without_a_file(tmp_path, monkeypatch):
    monkeypatch.setattr(us_bearu, "_download", lambda url, destination: False)
    assert us_bearu.download_month(2025, 1, str(tmp_path)) is None
