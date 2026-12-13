"""Batch cycle of the Lambda architecture: move the boundary D forward when the stream has closed
new days, then rebuild the batch views and publish D, the serving layer's switch between batch
days (<= D) and speed days (> D).

compute_boundary and publish are TV1's stand-ins (Kafka day_closed markers instead of the raw
archive); absorb, batch_views, cleanup_realtime and verify_merge only print the commands TV2's and
TV3's jobs will run. A run with no new closed day stops after has_new_days, so the cycle can run
often and cost one small pod; after that gate every non-zero exit is a failure (see aero_jobs.py).
"""
import datetime as dt

from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG, Param

import aero_jobs as jobs
from aero_common import DEFAULT_ARGS, job

with DAG(
    "aero_batch_cycle",
    schedule="*/30 * * * *",
    start_date=dt.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,  # two cycles would publish out of order
    is_paused_upon_creation=True,
    default_args={**DEFAULT_ARGS, "retries": 2},
    params={"master_end": Param(jobs.MASTER_END, type="string", description=(
        "Last day of the master dataset: days up to it are batch days already. Empty for none, as with "
        "the synthetic data, whose replay reads days the master has"))},
    tags=["aero", "tv1", "batch"],
    doc_md=__doc__,
):
    steps = jobs.BATCH_STEPS
    compute = job("compute_boundary", steps["compute_boundary"], do_xcom_push=True)
    new = ShortCircuitOperator(
        task_id="has_new_days",
        python_callable=lambda ti: bool(ti.xcom_pull(task_ids="compute_boundary")["new"]),
    )
    absorb = job("absorb", steps["absorb"], pool="spark_heavy")
    views = job("batch_views", steps["batch_views"], pool="spark_heavy")
    publish = job("publish", steps["publish"])
    cleanup = job("cleanup_realtime", steps["cleanup_realtime"])
    verify = job("verify_merge", steps["verify_merge"])
    compute >> new >> absorb >> views >> publish >> cleanup >> verify
