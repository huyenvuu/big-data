"""Monthly batch endpoint: BTS -> Cloud Storage -> BigQuery flights_raw -> serving layer.

A month is downloaded from the BTS pre-zipped files, the same source as batch/ingest_history.py.
Their CSV has the columns of flights_raw in the same order, which a CSV load needs because
BigQuery maps CSV columns by position. The header is checked before loading.

Each month is written to its own partition of flights_raw (the table is partitioned by month)
with WRITE_TRUNCATE, so loading a month again replaces it instead of adding a second copy.
"""

import logging
import os
import shutil
import tempfile
import time
import zipfile
from typing import List, Optional

import requests
from fastapi import APIRouter, HTTPException
from google.cloud import bigquery, storage

from app import config, serving_layer

router = APIRouter()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

BTS_PREZIP_URL = (
    "https://transtats.bts.gov/PREZIP/"
    "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{year}_{month}.zip"
)
HEADERS = {"User-Agent": "aero-monthly-api/1.0"}
# One call catches up a few months at most, to stay within the request timeout
MAX_MONTHS_PER_RUN = 3
BUCKET_LOCATION = "asia-east2"


class Loader:
    """The BigQuery table and Cloud Storage bucket of the monthly load."""

    def __init__(self, project_id: str, dataset_id: str = "aero_dataset", table_id: str = "flights_raw",
                 bucket_name: str = "aero_data"):
        self.project_id = project_id
        self.dataset_id = dataset_id
        self.bucket_name = bucket_name
        self.table_ref = f"{project_id}.{dataset_id}.{table_id}"
        self.bq_client = bigquery.Client(project=project_id)
        self.storage_client = storage.Client(project=project_id)


def make_loader(bucket_name: Optional[str] = None) -> Loader:
    return Loader(project_id=config.project_id(), bucket_name=bucket_name or config.bucket_name())


def partition(table_ref: str, year: int, month: int) -> str:
    """The partition of one month in a table partitioned by month."""
    return f"{table_ref}${year}{month:02d}"


def monthly_table(loader: Loader) -> bigquery.Table:
    """flights_raw, which must be partitioned by month on FlightDate to load a month into its partition."""
    table = loader.bq_client.get_table(loader.table_ref)
    partitioning = table.time_partitioning
    if not (partitioning and partitioning.type_ == bigquery.TimePartitioningType.MONTH
            and partitioning.field == "FlightDate"):
        raise HTTPException(
            status_code=409,
            detail=f"{loader.table_ref} must be partitioned by month on FlightDate. "
                   "Create it again with setup/setup_bigquery.py.",
        )
    return table


def is_published(year: int, month: int) -> bool:
    response = requests.head(BTS_PREZIP_URL.format(year=year, month=month), headers=HEADERS, timeout=60)
    if response.status_code == 404:
        return False
    response.raise_for_status()
    return True


def _download(url: str, destination: str, attempts: int = 4) -> bool:
    """Download to a file. Returns False when the server says the file does not exist."""
    for attempt in range(1, attempts + 1):
        try:
            with requests.get(url, headers=HEADERS, stream=True, timeout=120) as response:
                if response.status_code == 404:
                    return False
                response.raise_for_status()
                with open(destination, "wb") as f:
                    for chunk in response.iter_content(chunk_size=1 << 20):
                        f.write(chunk)
            return True
        except requests.RequestException as e:
            if attempt == attempts:
                raise
            logger.warning("Retry %d for %s: %s", attempt, url, e)
            time.sleep(5 * attempt)


def download_month(year: int, month: int, folder: str) -> Optional[str]:
    """Fetch one month from BTS and return the path of its CSV, or None if BTS has no file for it."""
    archive = os.path.join(folder, f"{year}_{month:02d}.zip")
    if not _download(BTS_PREZIP_URL.format(year=year, month=month), archive):
        return None
    path = os.path.join(folder, f"{year}_{month:02d}.csv")
    with zipfile.ZipFile(archive) as z:
        member = next((n for n in z.namelist() if n.lower().endswith(".csv")), None)
        if member is None:
            raise HTTPException(status_code=502, detail=f"No CSV in the BTS archive for {year}-{month:02d}")
        with z.open(member) as source, open(path, "wb") as target:
            shutil.copyfileobj(source, target, 1 << 20)
    os.remove(archive)
    return path


def csv_columns(path: str) -> List[str]:
    """Column names in the header of a BTS CSV. The trailing comma of each line adds an unnamed column."""
    with open(path, encoding="latin-1") as f:
        names = [name.strip().strip('"') for name in f.readline().strip().split(",")]
    while names and not names[-1]:
        names.pop()
    return names


def check_columns(path: str, schema: List[bigquery.SchemaField]) -> None:
    """A CSV load maps columns by position, so the file must have the table's columns in its order."""
    expected = [field.name for field in schema]
    found = csv_columns(path)
    if found != expected:
        first = next((i for i, pair in enumerate(zip(found, expected)) if pair[0] != pair[1]),
                     min(len(found), len(expected)))
        raise HTTPException(
            status_code=502,
            detail=(
                f"The BTS file does not have the columns of flights_raw: {len(found)} columns against "
                f"{len(expected)}, first difference at column {first + 1} "
                f"({found[first] if first < len(found) else 'none'} instead of "
                f"{expected[first] if first < len(expected) else 'none'})"
            ),
        )


def upload_month(loader: Loader, path: str, year: int, month: int) -> str:
    bucket = loader.storage_client.lookup_bucket(loader.bucket_name)
    if bucket is None:
        logger.info("Creating bucket %s", loader.bucket_name)
        bucket = loader.storage_client.create_bucket(loader.bucket_name, location=BUCKET_LOCATION)
    blob_path = f"{year}_{month:02d}.csv"
    bucket.blob(blob_path).upload_from_filename(path)
    uri = f"gs://{loader.bucket_name}/{blob_path}"
    logger.info("Uploaded %s", uri)
    return uri


def load_partition(loader: Loader, table: bigquery.Table, uri: str, year: int, month: int) -> int:
    """Replace the month's partition with the CSV. Returns the number of rows loaded."""
    job_config = bigquery.LoadJobConfig(
        schema=table.schema,
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        # Replaces only this month; a row of another month fails the job
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        allow_quoted_newlines=True,
        ignore_unknown_values=True,  # the empty column after the trailing comma
        max_bad_records=1000,
    )
    destination = partition(loader.table_ref, year, month)
    job = loader.bq_client.load_table_from_uri(uri, destination, job_config=job_config)
    logger.info("Load job %s: %s -> %s", job.job_id, uri, destination)
    job.result()
    if job.errors:
        logger.warning("Load job %s skipped bad records: %s", job.job_id, job.errors[:5])
    return job.output_rows


def count_month_rows(loader: Loader, year: int, month: int) -> int:
    query = (
        f"SELECT COUNT(*) AS n FROM `{loader.table_ref}` "
        f"WHERE Year = {int(year)} AND Month = {int(month)}"
    )
    return list(loader.bq_client.query(query).result())[0]["n"]


def latest_loaded_month(loader: Loader):
    query = f"SELECT MAX(FlightDate) AS latest FROM `{loader.table_ref}`"
    latest = list(loader.bq_client.query(query).result())[0]["latest"]
    return (latest.year, latest.month) if latest else None


def load_month(loader: Loader, year: int, month: int) -> dict:
    """Load one month into its partition of flights_raw. A month that is already there is left alone."""
    label = f"{year}-{month:02d}"
    table = monthly_table(loader)
    rows = count_month_rows(loader, year, month)
    if rows:
        logger.info("%s already has %s rows, not loading it again", label, f"{rows:,}")
        return {"month": label, "status": "already_loaded", "rows": rows}

    with tempfile.TemporaryDirectory() as folder:
        path = download_month(year, month, folder)
        if path is None:
            raise HTTPException(status_code=404, detail=f"BTS has not published {label}")
        check_columns(path, table.schema)
        uri = upload_month(loader, path, year, month)

    try:
        loaded = load_partition(loader, table, uri, year, month)
    except Exception as e:
        logger.exception("Loading %s failed", label)
        raise HTTPException(status_code=502, detail=f"BigQuery load failed for {label}. The CSV is at {uri}: {e}")
    logger.info("%s loaded: %s rows", label, f"{loaded:,}")
    return {"month": label, "status": "loaded", "rows": loaded, "gcs_path": uri}


def refresh_serving(loader: Loader) -> dict:
    """Recompute the batch views, so the serving layer reflects the master dataset."""
    try:
        return serving_layer.refresh(loader.bq_client, loader.project_id, loader.dataset_id)
    except Exception as e:
        logger.exception("Serving layer refresh failed")
        raise HTTPException(
            status_code=502,
            detail=f"The data is loaded but the serving layer refresh failed: {e}",
        )


@router.post("/collect-data/next")
def collect_next_months(bucket_name: Optional[str] = None):
    """Scheduled batch run: load every newly published month, then recompute the batch views."""
    loader = make_loader(bucket_name)
    latest = latest_loaded_month(loader)
    if latest is None:
        raise HTTPException(
            status_code=409,
            detail="flights_raw is empty. Load the history with batch.load_to_bigquery first.",
        )

    year, month = latest
    results = []
    while len(results) < MAX_MONTHS_PER_RUN:
        year, month = (year, month + 1) if month < 12 else (year + 1, 1)
        if not is_published(year, month):
            break
        results.append(load_month(loader, year, month))

    # Refresh even without new data, so a run that failed here last time heals itself
    return {"months": results, "serving": refresh_serving(loader)}


@router.post("/collect-data/{year}/{month}")
def to_big_query(year: int, month: int, bucket_name: Optional[str] = None):
    if not 1 <= month <= 12:
        raise HTTPException(status_code=422, detail="month must be 1 to 12")
    loader = make_loader(bucket_name)
    result = load_month(loader, year, month)
    result["serving"] = refresh_serving(loader)
    return result
