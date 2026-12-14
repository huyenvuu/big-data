"""The batch layer on HDFS, once a month.

prepare_hdfs -> archive -> compact -> add_new_months -> sync_to_hdfs -> batch_views
-> export_csv -> mapreduce -> compare -> (with retrain) train_model -> promote_model

Every step can be run again safely: months already in HDFS are skipped, the archiver continues from
its checkpoint, a day of /master is replaced as a whole and the views are rebuilt from scratch.
Needs HDFS (bash k8s/mode.sh hdfs) and the images and ConfigMap that k8s/airflow.sh up loads.
"""
import datetime as dt

from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG, Param

import aero_jobs as jobs
from aero_common import DEFAULT_ARGS, hadoop_job, job

with DAG(
    "aero_batch_hdfs",
    schedule="0 2 20 * *",  # BTS publishes a month two to three months late
    start_date=dt.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={**DEFAULT_ARGS, "retries": 1, "retry_delay": dt.timedelta(minutes=2)},
    params={
        "topic": Param("aviation.replay", type="string", description="Kafka topic to archive"),
        "output": Param(jobs.BTS_INCOMING, type="string"),
        "start": Param("2026-10", type="string", description="First month to fetch from BTS (YYYY-MM)"),
        "retrain": Param(False, type="boolean", description="Also train the delay model again (about 6 GB)"),
    },
    tags=["aero", "batch"],
    doc_md=__doc__,
):
    steps = jobs.hdfs_steps()

    def step(task_id):
        command, resources = steps[task_id]
        return job(task_id, command, resources=resources, pool="spark_heavy")

    chain = [hadoop_job("prepare_hdfs", jobs.PREPARE_HDFS, pool="spark_heavy")]
    chain += [step(t) for t in ("archive", "compact", "add_new_months", "sync_to_hdfs", "batch_views", "export_csv")]
    chain += [hadoop_job("mapreduce", jobs.MAPREDUCE, pool="spark_heavy"), step("compare")]
    chain += [ShortCircuitOperator(task_id="retrain_wanted", python_callable=lambda params: params["retrain"]),
              step("train_model"), step("promote_model")]
    for before, after in zip(chain, chain[1:]):
        before >> after
