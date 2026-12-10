"""Scheduled batch layer run: add newly published BTS months, then recompute the batch views.

Run once:       python -m flow.batch_recompute_flow --master /out/history --speed /out/aviation_flights_us --serving /out/serving --once
Keep scheduled: the same command without --once (Prefect serves it on --cron)

With --retrain-model <folder> --registry <folder> it also trains the delay model again into <folder>
and keeps it in the registry, which uses it only if it is not worse (ml/registry.py). The training
needs about 5 GB of driver memory, set through PYSPARK_SUBMIT_ARGS.

In Google Cloud the same job is Cloud Scheduler calling the monthly API,
see setup/schedule_batch.sh.
"""

import argparse
import datetime as dt
import subprocess
import sys

from prefect import flow, get_run_logger, task

from batch.ingest_history import ingest
from ml import registry

# BTS publishes a month with a delay of two to three months
DEFAULT_CRON = "0 2 20 * *"


@task(retries=2, retry_delay_seconds=600)
def add_new_months(master: str):
    today = dt.date.today()
    last_month = (today.year, today.month - 1) if today.month > 1 else (today.year - 1, 12)
    added, unavailable = ingest(master, end=last_month)
    get_run_logger().info("Added %d months, %d not published yet", len(added), len(unavailable))
    return [f"{y}-{m:02d}" for y, m in added]


@task
def recompute_views(master: str, speed: str, serving: str):
    subprocess.run(
        [sys.executable, "-m", "serving.local_serving", "--master", master, "--speed", speed, "--output", serving],
        check=True,
    )


@task
def retrain_model(master: str, output: str):
    subprocess.run([sys.executable, "-m", "ml.delay_prediction", "--master", master, "--output", output], check=True)


@task
def promote_model(candidate: str, registry_dir: str):
    row = registry.promote(candidate, registry_dir)
    get_run_logger().info("Model %s %s: %s", row["version"], "promoted" if row["promoted"] else "kept", row["reason"])
    return row


@flow(name="aero-batch-recompute")
def batch_recompute(master: str, speed: str, serving: str, retrain: str = "", registry_dir: str = ""):
    added = add_new_months(master)
    # The views are rebuilt on every run, so a run that failed here last time heals itself
    recompute_views(master, speed, serving)
    if retrain:
        retrain_model(master, retrain)
        promote_model(retrain, registry_dir)
    return added


def main():
    parser = argparse.ArgumentParser(description="Scheduled batch recompute")
    parser.add_argument("--master", required=True)
    parser.add_argument("--speed", required=True)
    parser.add_argument("--serving", required=True)
    parser.add_argument("--once", action="store_true", help="Run now and exit")
    parser.add_argument("--cron", default=DEFAULT_CRON)
    parser.add_argument("--retrain-model", default="", help="Train the delay model again into this folder")
    parser.add_argument("--registry", default="", help="Model registry that decides whether to use it")
    args = parser.parse_args()
    if bool(args.retrain_model) != bool(args.registry):
        parser.error("--retrain-model and --registry go together")

    parameters = {"master": args.master, "speed": args.speed, "serving": args.serving,
                  "retrain": args.retrain_model, "registry_dir": args.registry}
    if args.once:
        batch_recompute(**parameters)
    else:
        batch_recompute.serve(name="monthly", cron=args.cron, parameters=parameters)


if __name__ == "__main__":
    main()
