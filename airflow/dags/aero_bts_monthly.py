"""New BTS months into /shared/bts, once a month (replaces flow/batch_recompute_flow.py's download).

BTS publishes month M late in month M+2, so the run on the 28th asks for every month from
params.start to two months back (`ingest_history --end latest`). Months already in the folder are
skipped; a month BTS has not published yet is logged as unavailable and asked for again next run.
New months go to /shared/bts in the master's layout, not into the master: moving one into the
holdout (replayed by aero_replay) is the operator's step. Needs a network that reaches
transtats.bts.gov.
"""
import datetime as dt

from airflow.sdk import DAG, Param

import aero_jobs as jobs
from aero_common import DEFAULT_ARGS, job

with DAG(
    "aero_bts_monthly",
    schedule="0 3 28 * *",
    start_date=dt.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
    params={
        "output": Param(jobs.BTS_INCOMING, type="string"),
        "start": Param("2026-10", type="string", description="First month to fetch (YYYY-MM): the one after the holdout"),
    },
    tags=["aero", "tv1", "batch"],
    doc_md=__doc__,
):
    # a month is written to a temporary file and renamed, so a retry after a reset connection is safe
    job("fetch", jobs.python_command("batch.ingest_history", jobs.bts_monthly_args()),
        avoid_zone="zone-c", retries=2, retry_delay=dt.timedelta(minutes=10),
        execution_timeout=dt.timedelta(hours=3))
