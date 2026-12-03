"""Serving layer of the lambda architecture.

The SQL in app/sql is the single definition of every view. This module applies it to
BigQuery; serving/local_serving.py applies the same files with Spark.

Usage: python -m app.serving_layer --project-id <id> [--dataset-id aero_dataset]
"""

import argparse
import logging
import os

from google.api_core import exceptions
from google.cloud import bigquery

logger = logging.getLogger(__name__)

SQL_DIR = os.path.join(os.path.dirname(__file__), "sql")

# Batch views are rebuilt as tables; the others are views, so they are always current.
# The order matters: each entry only reads from the ones above it.
BATCH_VIEWS = ["batch_daily", "batch_route", "batch_airport"]
SPEED_VIEWS = ["speed_flights", "speed_daily", "serving_daily", "serving_live_flights"]


def render(name, tables):
    """Return the SQL of a view with its table names filled in."""
    with open(os.path.join(SQL_DIR, f"{name}.sql"), encoding="utf-8") as f:
        return f.read().format(**tables)


def table_names(project_id, dataset_id, flights_table="flights_raw", speed_table="aviation_flights_us"):
    def ref(table):
        return f"`{project_id}.{dataset_id}.{table}`"

    names = {name: ref(name) for name in BATCH_VIEWS + SPEED_VIEWS}
    names["flights"] = ref(flights_table)
    names["speed_events"] = ref(speed_table)
    return names


def refresh_batch_views(client, tables):
    for name in BATCH_VIEWS:
        logger.info("Rebuilding %s", name)
        client.query(f"CREATE OR REPLACE TABLE {tables[name]} AS\n{render(name, tables)}").result()


def create_speed_views(client, tables):
    """Create the views over the speed layer. Returns False while it has no table yet."""
    try:
        client.get_table(tables["speed_events"].strip("`"))
    except exceptions.NotFound:
        logger.warning("%s does not exist yet, skipping the real-time views", tables["speed_events"])
        return False
    for name in SPEED_VIEWS:
        logger.info("Creating view %s", name)
        client.query(f"CREATE OR REPLACE VIEW {tables[name]} AS\n{render(name, tables)}").result()
    return True


def refresh(client, project_id, dataset_id="aero_dataset"):
    tables = table_names(project_id, dataset_id)
    refresh_batch_views(client, tables)
    return {"batch_views": BATCH_VIEWS, "speed_views_created": create_speed_views(client, tables)}


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Rebuild the serving layer in BigQuery")
    parser.add_argument("--project-id", default=os.environ.get("GCP_PROJECT_ID"),
                        required=not os.environ.get("GCP_PROJECT_ID"))
    parser.add_argument("--dataset-id", default="aero_dataset")
    args = parser.parse_args()
    print(refresh(bigquery.Client(project=args.project_id), args.project_id, args.dataset_id))


if __name__ == "__main__":
    main()
