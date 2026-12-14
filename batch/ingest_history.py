"""Build the batch layer's master dataset: BTS on-time records as Parquet, one file per month.

Sources:
  * BTS pre-zipped monthly files (the primary source).
  * Harvard Dataverse "Data Expo 2009" copy of the same BTS table (CC0), used for
    the 1987-2008 months that BTS does not serve (1990-1999 as of December 2026).

Re-running only fetches months that are not in the dataset yet.

Usage: python -m batch.ingest_history --output /out/history
"""

import argparse
import datetime as dt
import hashlib
import json
import logging
import os
import tempfile
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import requests

logger = logging.getLogger(__name__)

BTS_URL = (
    "https://transtats.bts.gov/PREZIP/"
    "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{year}_{month}.zip"
)
DATAVERSE_API = "https://dataverse.harvard.edu/api"
DATAVERSE_DOI = "doi:10.7910/DVN/HG7NV7"
DATAVERSE_YEARS = range(1987, 2009)
FIRST_MONTH = (1987, 10)
HEADERS = {"User-Agent": "aero-batch-ingest/1.0"}

# Column names follow the BigQuery flights_raw table
SCHEMA = pa.schema(
    [
        ("Year", pa.int32()),
        ("Month", pa.int32()),
        ("DayofMonth", pa.int32()),
        ("DayOfWeek", pa.int32()),
        ("FlightDate", pa.date32()),
        ("Reporting_Airline", pa.string()),
        ("Tail_Number", pa.string()),
        ("Flight_Number_Reporting_Airline", pa.string()),
        ("Origin", pa.string()),
        ("OriginState", pa.string()),
        ("Dest", pa.string()),
        ("DestState", pa.string()),
        ("CRSDepTime", pa.int32()),
        ("DepDelay", pa.float64()),
        ("DepDel15", pa.float64()),
        ("CRSArrTime", pa.int32()),
        ("ArrDelay", pa.float64()),
        ("ArrDel15", pa.float64()),
        ("Cancelled", pa.float64()),
        ("CancellationCode", pa.string()),
        ("Diverted", pa.float64()),
        ("CRSElapsedTime", pa.float64()),
        ("Distance", pa.float64()),
        ("CarrierDelay", pa.float64()),
        ("WeatherDelay", pa.float64()),
        ("NASDelay", pa.float64()),
        ("SecurityDelay", pa.float64()),
        ("LateAircraftDelay", pa.float64()),
    ]
)

# Data Expo column name -> flights_raw column name (only the ones that differ)
EXPO_RENAMES = {
    "UniqueCarrier": "Reporting_Airline",
    "TailNum": "Tail_Number",
    "FlightNum": "Flight_Number_Reporting_Airline",
}
EXPO_MISSING = {"FlightDate", "OriginState", "DestState", "DepDel15", "ArrDel15"}

# Parsing a month takes a few hundred MB, so downloads run wider than conversions
_convert_slots = threading.Semaphore(2)


def parquet_path(output, year, month):
    return os.path.join(output, "flights", f"{year}_{month:02d}.parquet")


def manifest_path(output, year, month):
    return os.path.join(output, "manifest", f"{year}_{month:02d}.json")


def is_ingested(output, year, month):
    return os.path.exists(parquet_path(output, year, month)) and os.path.exists(
        manifest_path(output, year, month)
    )


def _write_month(output, year, month, table, source):
    path = parquet_path(output, year, month)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(table, path + ".tmp", compression="zstd")
    os.replace(path + ".tmp", path)

    meta = manifest_path(output, year, month)
    os.makedirs(os.path.dirname(meta), exist_ok=True)
    with open(meta, "w", encoding="utf-8") as f:
        json.dump({"year": year, "month": month, "rows": table.num_rows, "source": source}, f)


def _download(url, destination, params=None, attempts=4):
    """Download to a file. Returns False when the server says the file does not exist."""
    for attempt in range(1, attempts + 1):
        try:
            with requests.get(url, params=params, headers=HEADERS, stream=True, timeout=120) as r:
                if r.status_code == 404:
                    return False
                r.raise_for_status()
                with open(destination, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1 << 20):
                        f.write(chunk)
                expected = r.headers.get("Content-Length")
                if expected and not r.headers.get("Content-Encoding"):
                    if os.path.getsize(destination) != int(expected):
                        raise IOError("truncated download")
            return True
        except (requests.RequestException, IOError) as e:
            if attempt == attempts:
                raise
            logger.warning("Retry %d for %s: %s", attempt, url, e)
            time.sleep(5 * attempt)


def ingest_bts_month(output, year, month):
    """Fetch one month from BTS. Returns False if BTS has no file for it."""
    url = BTS_URL.format(year=year, month=month)
    with tempfile.TemporaryDirectory() as tmp:
        archive = os.path.join(tmp, "month.zip")
        if not _download(url, archive):
            return False
        with _convert_slots, zipfile.ZipFile(archive) as z:
            member = next(n for n in z.namelist() if n.lower().endswith(".csv"))
            with z.open(member) as f:
                table = pacsv.read_csv(
                    f,
                    read_options=pacsv.ReadOptions(encoding="latin-1"),
                    convert_options=pacsv.ConvertOptions(
                        include_columns=SCHEMA.names,
                        column_types={field.name: field.type for field in SCHEMA},
                        strings_can_be_null=True,
                    ),
                )
            _write_month(output, year, month, table.cast(SCHEMA), url)
    return True


def expo_to_flights(table):
    """Convert a Data Expo table to the flights_raw columns."""
    table = table.rename_columns([EXPO_RENAMES.get(n, n) for n in table.column_names])
    n = table.num_rows
    dates = pa.array(
        [
            dt.date(y, m, d)
            for y, m, d in zip(
                table["Year"].to_pylist(),
                table["Month"].to_pylist(),
                table["DayofMonth"].to_pylist(),
            )
        ],
        pa.date32(),
    )
    derived = {"FlightDate": dates, "OriginState": pa.nulls(n, pa.string()), "DestState": pa.nulls(n, pa.string())}
    for flag, delay in (("DepDel15", "DepDelay"), ("ArrDel15", "ArrDelay")):
        # Same definition as BTS: delayed by 15 minutes or more, null when the delay is unknown
        derived[flag] = pc.cast(pc.greater_equal(table[delay], 15.0), pa.float64())
    return pa.table(
        [derived[name] if name in derived else table[name] for name in SCHEMA.names],
        schema=SCHEMA,
    )


def ingest_expo_year(output, year, months):
    """Fetch the given months of one year from the Dataverse copy."""
    listing = requests.get(
        f"{DATAVERSE_API}/datasets/:persistentId/",
        params={"persistentId": DATAVERSE_DOI},
        headers=HEADERS,
        timeout=120,
    )
    listing.raise_for_status()
    files = {f["dataFile"]["filename"]: f["dataFile"] for f in listing.json()["data"]["latestVersion"]["files"]}
    meta = files[f"{year}.csv.bz2"]
    url = f"{DATAVERSE_API}/access/datafile/{meta['id']}"

    columns = [n for n in SCHEMA.names if n not in EXPO_MISSING]
    original = {v: k for k, v in EXPO_RENAMES.items()}
    types = {original.get(n, n): SCHEMA.field(n).type for n in columns}

    with tempfile.TemporaryDirectory() as tmp:
        archive = os.path.join(tmp, f"{year}.csv.bz2")
        if not _download(url, archive):
            raise RuntimeError(f"Dataverse file for {year} is missing")
        digest = hashlib.md5()
        with open(archive, "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                digest.update(chunk)
        if digest.hexdigest() != meta["md5"]:
            raise RuntimeError(f"MD5 mismatch for {year}.csv.bz2")

        with _convert_slots:
            parts = {month: [] for month in months}
            with pa.input_stream(archive, compression="bz2") as stream:
                reader = pacsv.open_csv(
                    stream,
                    read_options=pacsv.ReadOptions(encoding="latin-1", block_size=8 << 20),
                    convert_options=pacsv.ConvertOptions(
                        include_columns=list(types),
                        column_types=types,
                        null_values=["", "NA"],
                        strings_can_be_null=True,
                    ),
                )
                for batch in reader:
                    chunk = pa.Table.from_batches([batch])
                    for month in months:
                        selected = chunk.filter(pc.equal(chunk["Month"], month))
                        if selected.num_rows:
                            parts[month].append(expo_to_flights(selected))
            for month, tables in parts.items():
                if not tables:
                    raise RuntimeError(f"No rows for {year}-{month:02d} in the Dataverse file")
                _write_month(output, year, month, pa.concat_tables(tables), url)


def month_range(start, end):
    year, month = start
    while (year, month) <= end:
        yield year, month
        year, month = (year, month + 1) if month < 12 else (year + 1, 1)


def ingest(output, start=FIRST_MONTH, end=(2024, 12), workers=6):
    """Ingest every missing month in [start, end]. Returns (added, unavailable)."""
    wanted = [m for m in month_range(start, end) if not is_ingested(output, *m)]
    logger.info("%d months to ingest", len(wanted))
    added, unavailable, failed = [], [], []

    with ThreadPoolExecutor(workers) as pool:
        jobs = {pool.submit(ingest_bts_month, output, y, m): (y, m) for y, m in wanted}
        for job in as_completed(jobs):
            ym = jobs[job]
            try:
                (added if job.result() else unavailable).append(ym)
            except Exception:
                logger.exception("Failed: %d-%02d", *ym)
                failed.append(ym)
            if (len(added) + len(unavailable) + len(failed)) % 25 == 0:
                logger.info("BTS: %d added, %d unavailable, %d failed", len(added), len(unavailable), len(failed))

    fallback = {}
    for year, month in unavailable:
        if year in DATAVERSE_YEARS:
            fallback.setdefault(year, []).append(month)
    for year, months in sorted(fallback.items()):
        logger.info("BTS has no %d, using the Dataverse copy for %d months", year, len(months))
        ingest_expo_year(output, year, sorted(months))
        added += [(year, m) for m in months]
        unavailable = [ym for ym in unavailable if ym[0] != year]

    if failed:
        raise RuntimeError(f"{len(failed)} months failed, run again to retry: {sorted(failed)[:10]}")
    return sorted(added), sorted(unavailable)


def parse_month(text, today=None):
    """YYYY-MM, or "latest": two months before today (UTC), the newest month BTS may have published
    (it publishes month M late in month M+2)."""
    if text == "latest":
        today = today or dt.datetime.now(dt.timezone.utc).date()
        months = today.year * 12 + today.month - 1 - 2
        return months // 12, months % 12 + 1
    year, month = text.split("-")
    return int(year), int(month)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Build the BTS master dataset")
    parser.add_argument("--output", required=True, help="Folder of the master dataset")
    parser.add_argument("--start", type=parse_month, default=FIRST_MONTH, help="YYYY-MM")
    parser.add_argument("--end", type=parse_month, default=(2024, 12), help="YYYY-MM or latest")
    parser.add_argument("--workers", type=int, default=6)
    args = parser.parse_args()

    added, unavailable = ingest(args.output, args.start, args.end, args.workers)
    logger.info("Added %d months. Unavailable: %s", len(added), unavailable or "none")


if __name__ == "__main__":
    main()
