"""The whole batch layer on the cluster, orchestrated with Prefect.

    archive_stream        Kafka -> HDFS /raw (batch/archiver.py), then one file per day in /master/aviation
    add_new_months        new BTS months -> the local master dataset (batch/ingest_history.py)
    sync_to_hdfs          months missing in HDFS -> /history (batch/hdfs_sync.py)
    verify_master         every local month is in HDFS with its manifest
    spark_batch_views     Spark recomputes batch_daily, batch_route, batch_airport -> HDFS /views
    mapreduce_batch_daily MapReduce computes batch_daily again and is compared with Spark

Every step can be run again safely: months and days already present are skipped or replaced,
the archiver continues from its checkpoint, and the views are rebuilt from scratch.
So a run that failed half way heals itself on the next one. Failed tasks are retried.

Runs on your own machine and drives the kind cluster through kubectl and the k8s/*.sh scripts
(Git Bash on Windows). The cluster and HDFS must be up: k8s/cluster.sh up, k8s/hdfs.sh up.

  uv run python -m flow.batch_hdfs_flow --master out/history --once            run now
  uv run python -m flow.batch_hdfs_flow --master out/history                   serve on the monthly cron
  uv run python -m flow.batch_hdfs_flow --master out/history --once --no-download --no-mapreduce

See the runs in the Prefect UI: `uv run prefect server start`, then http://127.0.0.1:4200
(start the server before the flow, in another terminal).

flow/batch_recompute_flow.py is the older, local-only version of this flow (no cluster, no HDFS).
"""

import argparse
import datetime as dt
import os
import shutil
import subprocess

from prefect import flow, get_run_logger, task

from batch import hdfs_sync
from batch.ingest_history import ingest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# NOTE [THONG NHAT - voi Trung]: Trung dung Airflow cho phan ingestion. Neu nhom chot dung
# chung 1 cong cu thi flow nay chuyen thanh DAG (moi @task = 1 task Airflow, giu nguyen lenh).
# Lich mac dinh: 02:00 ngay 20 hang thang (BTS cong bo du lieu tre 2-3 thang).
DEFAULT_CRON = "0 2 20 * *"
DEFAULT_TOPIC = "aviation.replay"  # NOTE [THONG NHAT TEN - voi Trung]: "aviation.flights" khi chay that


def bash():
    """Git Bash on Windows (plain `bash` there may be WSL, which has no kubectl context)."""
    if os.environ.get("AERO_BASH"):
        return os.environ["AERO_BASH"]
    for candidate in (r"C:\Program Files\Git\bin\bash.exe", r"C:\Program Files (x86)\Git\bin\bash.exe"):
        if os.path.exists(candidate):
            return candidate
    return shutil.which("bash") or "bash"


def run_script(script, env=None):
    """Run a k8s/*.sh script, send its output to the Prefect log, fail the task if it fails."""
    logger = get_run_logger()
    process = subprocess.Popen(
        [bash(), script], cwd=ROOT, env={**os.environ, **(env or {})},
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace",
    )
    for line in process.stdout:
        logger.info(line.rstrip())
    if process.wait() != 0:
        raise RuntimeError(f"{script} failed with exit code {process.returncode}")


@task(retries=1, retry_delay_seconds=60)
def archive_stream(topic: str):
    run_script("k8s/archiver.sh", {"TOPIC": topic})


@task(retries=2, retry_delay_seconds=600)
def add_new_months(master: str):
    today = dt.date.today()
    last_month = (today.year, today.month - 1) if today.month > 1 else (today.year - 1, 12)
    added, unavailable = ingest(master, end=last_month)
    get_run_logger().info("Added %d months, %d not published yet", len(added), len(unavailable))
    return [f"{y}-{m:02d}" for y, m in added]


@task(retries=2, retry_delay_seconds=30)
def sync_to_hdfs(master: str):
    copied = hdfs_sync.sync(master)
    get_run_logger().info("Copied %d months into HDFS", len(copied))
    return copied


@task
def verify_master(master: str):
    local, in_hdfs = hdfs_sync.local_months(master), hdfs_sync.hdfs_months()
    missing = sorted(local - in_hdfs)
    if missing:
        raise RuntimeError(f"{len(missing)} months are not in HDFS: {missing[:10]}")
    get_run_logger().info("HDFS holds all %d months of the master dataset", len(local))
    return len(local)


@task(retries=1, retry_delay_seconds=120)
def spark_batch_views():
    run_script("k8s/batch-layer.sh")


@task(retries=1, retry_delay_seconds=120)
def mapreduce_batch_daily(start_year: int = 0, end_year: int = 0):
    env = {}
    if start_year:
        env["START_YEAR"] = str(start_year)
    if end_year:
        env["END_YEAR"] = str(end_year)
    run_script("k8s/mapreduce.sh", env)


@flow(name="aero-batch-layer-hdfs")
def batch_layer(master: str, topic: str = DEFAULT_TOPIC, download: bool = True, archive: bool = True,
                mapreduce: bool = True, mr_start_year: int = 0, mr_end_year: int = 0):
    if archive:
        archive_stream(topic)
    if download:
        add_new_months(master)
    sync_to_hdfs(master)
    verify_master(master)
    # The views are recomputed from the whole master dataset on every run (the batch layer's rule)
    spark_batch_views()
    if mapreduce:
        mapreduce_batch_daily(mr_start_year, mr_end_year)


def main():
    parser = argparse.ArgumentParser(description="Batch layer on the cluster, with Prefect")
    parser.add_argument("--master", required=True, help="Local master dataset folder (flights/, manifest/)")
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--no-download", action="store_true", help="Do not fetch new months from BTS")
    parser.add_argument("--no-archive", action="store_true", help="Do not archive Kafka")
    parser.add_argument("--no-mapreduce", action="store_true")
    parser.add_argument("--mr-start-year", type=int, default=0)
    parser.add_argument("--mr-end-year", type=int, default=0)
    parser.add_argument("--once", action="store_true", help="Run now and exit")
    parser.add_argument("--cron", default=DEFAULT_CRON)
    args = parser.parse_args()

    parameters = {
        "master": os.path.abspath(args.master), "topic": args.topic, "download": not args.no_download,
        "archive": not args.no_archive, "mapreduce": not args.no_mapreduce,
        "mr_start_year": args.mr_start_year, "mr_end_year": args.mr_end_year,
    }
    if args.once:
        batch_layer(**parameters)
    else:
        batch_layer.serve(name="monthly-hdfs", cron=args.cron, parameters=parameters)


if __name__ == "__main__":
    main()
