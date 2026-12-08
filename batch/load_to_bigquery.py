"""Load the master dataset built by batch.ingest_history into BigQuery flights_raw.

This is how flights_raw gets its full history, including 1990-1999, which BTS no
longer serves. Months already in the table are skipped, so the command can be rerun.
A month whose row count differs from the master dataset is reported and left alone.

Each month replaces its own partition (WRITE_TRUNCATE on flights_raw$YYYYMM), so a month
loaded twice, for example by a retry after a lost response, is still there only once.

Columns that the master dataset does not keep stay empty in flights_raw.

Usage:
    python -m setup.setup_bigquery          (once, creates the table)
    python -m batch.load_to_bigquery --master /out/history --project-id <id>
"""

import argparse
import io
import json
import logging
import os
from concurrent.futures import ThreadPoolExecutor, as_completed

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from google.cloud import bigquery

from batch.ingest_history import parquet_path, parse_month

logger = logging.getLogger(__name__)

# REQUIRED in flights_raw, so they must be required in the uploaded file too
REQUIRED = ["Year", "Quarter", "Month", "DayofMonth", "DayOfWeek", "FlightDate"]


def prepare(table):
    """Give a master dataset month the column types of flights_raw."""
    quarter = pc.cast(pc.add(pc.divide(pc.subtract(table["Month"], 1), 3), 1), pa.int32())
    table = table.add_column(1, "Quarter", quarter)

    number = "Flight_Number_Reporting_Airline"
    table = table.set_column(
        table.schema.get_field_index(number), number, pc.cast(table[number], pa.int64())
    )
    return table.cast(
        pa.schema([pa.field(f.name, f.type, nullable=f.name not in REQUIRED) for f in table.schema])
    )


def master_months(master, start=None, end=None):
    """Return {(year, month): rows} for the months in the master dataset."""
    folder = os.path.join(master, "manifest")
    months = {}
    for name in sorted(os.listdir(folder)):
        if not name.endswith(".json"):
            continue
        with open(os.path.join(folder, name), encoding="utf-8") as f:
            entry = json.load(f)
        key = (entry["year"], entry["month"])
        if (start is None or key >= start) and (end is None or key <= end):
            months[key] = entry["rows"]
    return months


def table_months(client, table_ref):
    """Return {(year, month): rows} for the months already in the table."""
    query = f"SELECT Year, Month, COUNT(*) AS n FROM `{table_ref}` GROUP BY Year, Month"
    return {(row["Year"], row["Month"]): row["n"] for row in client.query(query).result()}


def partition(table_ref, year, month):
    """The partition of one month in a table partitioned by month."""
    return f"{table_ref}${year}{month:02d}"


# BigQuery type -> Arrow type, for the empty columns of complete()
ARROW_TYPES = {
    "INTEGER": pa.int64(), "INT64": pa.int64(), "FLOAT": pa.float64(), "FLOAT64": pa.float64(),
    "STRING": pa.string(), "DATE": pa.date32(), "BOOLEAN": pa.bool_(), "BOOL": pa.bool_(),
}


def complete(data, schema):
    """Add the table's other columns, empty, so the upload has exactly the table's schema."""
    for field in schema:
        if field.name not in data.column_names:
            data = data.append_column(pa.field(field.name, ARROW_TYPES[field.field_type], nullable=True),
                                      pa.nulls(data.num_rows, ARROW_TYPES[field.field_type]))
    return data


def load_month(client, table, master, year, month):
    data = complete(prepare(pq.read_table(parquet_path(master, year, month))), table.schema)
    buffer = io.BytesIO()
    pq.write_table(data, buffer)
    buffer.seek(0)
    config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        # Replaces only this month; a row of another month fails the job
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        # The table's own schema, so replacing a partition never touches the table's columns
        schema=table.schema,
    )
    destination = partition(f"{table.project}.{table.dataset_id}.{table.table_id}", year, month)
    client.load_table_from_file(buffer, destination, job_config=config).result()


def check_table(client, table_ref):
    table = client.get_table(table_ref)  # NotFound: run setup/setup_bigquery.py first
    partitioning = table.time_partitioning
    if partitioning and partitioning.type_ == bigquery.TimePartitioningType.DAY:
        raise SystemExit(
            f"{table_ref} is partitioned by day. The full history needs about 13,600 days and "
            "BigQuery allows 10,000 partitions per table. Create the table again with "
            "setup/setup_bigquery.py, which partitions it by month."
        )
    if not (partitioning and partitioning.type_ == bigquery.TimePartitioningType.MONTH
            and partitioning.field == "FlightDate"):
        raise SystemExit(
            f"{table_ref} is not partitioned by month on FlightDate, so a month cannot replace its own "
            "partition. Create the table again with setup/setup_bigquery.py."
        )
    return table


def load(client, table_ref, master, start=None, end=None, workers=4, dry_run=False):
    table = check_table(client, table_ref)
    wanted = master_months(master, start, end)
    if not wanted:
        raise SystemExit(f"No months found in {master}")

    present = table_months(client, table_ref)
    missing = [m for m in wanted if not present.get(m)]
    mismatched = [m for m in wanted if present.get(m) and present[m] != wanted[m]]
    skipped = len(wanted) - len(missing) - len(mismatched)
    logger.info(
        "%d months in the master dataset: %d to load, %d already loaded, %d with a different row count",
        len(wanted), len(missing), skipped, len(mismatched),
    )
    for year, month in mismatched:
        logger.warning(
            "%d-%02d: table has %s rows, master dataset has %s. Not touched.",
            year, month, f"{present[year, month]:,}", f"{wanted[year, month]:,}",
        )
    if dry_run:
        return {"to_load": missing, "mismatched": mismatched, "failed": []}

    failed = []
    with ThreadPoolExecutor(workers) as pool:
        jobs = {pool.submit(load_month, client, table, master, y, m): (y, m) for y, m in missing}
        for done, job in enumerate(as_completed(jobs), 1):
            year, month = jobs[job]
            try:
                job.result()
                logger.info("%d-%02d loaded (%d/%d)", year, month, done, len(missing))
            except Exception:
                logger.exception("%d-%02d failed", year, month)
                failed.append((year, month))

    # Trust the table, not the job results
    present = table_months(client, table_ref)
    wrong = [m for m in missing if present.get(m) != wanted[m] and m not in failed]
    for year, month in wrong:
        logger.error(
            "%d-%02d: expected %s rows after loading, found %s",
            year, month, f"{wanted[year, month]:,}", f"{present.get((year, month), 0):,}",
        )
    return {"to_load": missing, "mismatched": mismatched, "failed": sorted(failed + wrong)}


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Load the master dataset into BigQuery")
    parser.add_argument("--master", required=True, help="Folder built by batch.ingest_history")
    parser.add_argument("--project-id", default=os.environ.get("GCP_PROJECT_ID"))
    parser.add_argument("--dataset-id", default="aero_dataset")
    parser.add_argument("--table-id", default="flights_raw")
    parser.add_argument("--start", type=parse_month, help="YYYY-MM")
    parser.add_argument("--end", type=parse_month, help="YYYY-MM")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--dry-run", action="store_true", help="Only report what would be loaded")
    args = parser.parse_args()
    if not args.project_id:
        parser.error("give --project-id or set GCP_PROJECT_ID")

    table_ref = f"{args.project_id}.{args.dataset_id}.{args.table_id}"
    result = load(
        bigquery.Client(project=args.project_id), table_ref, args.master,
        args.start, args.end, args.workers, args.dry_run,
    )
    if result["failed"]:
        raise SystemExit(f"{len(result['failed'])} months failed, run again to retry")
    if result["mismatched"]:
        raise SystemExit(f"{len(result['mismatched'])} months differ from the master dataset, see above")


if __name__ == "__main__":
    main()
