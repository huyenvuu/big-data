"""The monthly endpoint with Google Cloud and BTS replaced by stand-ins."""

import datetime as dt
from unittest import mock

import pytest
from fastapi.testclient import TestClient

from app.api.v1.endpoints import us_bearu
from app.main import app


class Loader:
    """Stands in for DataLoader: flights_raw holds the months in .rows."""

    project_id, dataset_id, table_ref, bucket_name = "p", "d", "p.d.flights_raw", "b"

    def __init__(self, rows, fail=False):
        self.rows, self.fail, self.loaded = rows, fail, []
        self.bq_client = mock.Mock()

    def load_year_range(self, start_year, end_year, start_month, end_month, batch_size):
        self.loaded.append((start_year, start_month))
        return {"failed_batches": int(self.fail), "successful_batches": int(not self.fail)}

    def print_summary(self, stats):
        pass


@pytest.fixture
def run(monkeypatch):
    def run(loader, published=()):
        monkeypatch.setattr(us_bearu, "make_loader", lambda bucket=None: loader)
        monkeypatch.setattr(us_bearu, "count_month_rows", lambda ld, y, m: ld.rows.get((y, m), 0))
        monkeypatch.setattr(us_bearu, "latest_loaded_month", lambda ld: max(ld.rows) if ld.rows else None)
        monkeypatch.setattr(us_bearu, "is_published", lambda y, m: (y, m) in published)
        monkeypatch.setattr(us_bearu, "collect_data_to_gcs", lambda y, m, bucket: f"gs://b/{y}_{m:02d}.csv")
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


def test_loading_by_get_is_refused(run):
    assert run(Loader({})).get("/api/v1/us_bearu/collect-data/2025/1").status_code == 405


def test_latest_loaded_month_reads_the_newest_date():
    loader = mock.Mock(table_ref="t")
    loader.bq_client.query.return_value.result.return_value = [{"latest": dt.date(2024, 12, 31)}]
    assert us_bearu.latest_loaded_month(loader) == (2024, 12)
