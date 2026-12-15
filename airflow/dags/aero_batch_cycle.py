"""Batch cycle of the Lambda architecture: move the boundary D forward when the stream has closed
new days, then rebuild the batch views and publish D, the serving layer's switch between batch
days (<= D) and speed days (> D).

compute_boundary and publish are TV1's stand-ins (Kafka day_closed markers instead of the raw
archive). archive, absorb (batch/absorb.py) and batch_views run for real; cleanup_realtime and
verify_merge only print the commands TV3's jobs will run.
"""
import datetime as dt

from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG, Param

import aero_jobs as jobs
from aero_common import DEFAULT_ARGS, hadoop_job, job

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
        "the synthetic data, whose replay reads days the master has")),
            # Mới: lệnh archive của jobs.hdfs_steps() đọc {{ params.topic }}
            "topic": Param("aviation.replay", type="string",
                           description="Kafka topic archived into HDFS before absorb")},
    tags=["aero", "tv1", "batch"],
    doc_md=__doc__,
):
    steps = jobs.BATCH_STEPS
    archive_command, _ = jobs.hdfs_steps()["archive"]  # Kafka -> /raw/aviation/<topic>, tiếp từ checkpoint
    compute = job("compute_boundary", steps["compute_boundary"], do_xcom_push=True)
    new = ShortCircuitOperator(
        task_id="has_new_days",
        python_callable=lambda ti: bool(ti.xcom_pull(task_ids="compute_boundary")["new"]),
    )
    # Mở các thư mục HDFS cho user Spark (/history, /raw, /checkpoints...), như aero_batch_hdfs.
    # Chạy lại an toàn: mkdir -p và chmod không thay đổi dữ liệu
    prepare = hadoop_job("prepare_hdfs", jobs.PREPARE_HDFS, pool="spark_heavy")
    # Archive trước, để archive đã có day_closed của D khi absorb kiểm tra
    archive = job("archive", archive_command, resources="spark", pool="spark_heavy")
    absorb = job("absorb", steps["absorb"], resources="spark", pool="spark_heavy")
    views = job("batch_views", steps["batch_views"], resources="spark", pool="spark_heavy")
    publish = job("publish", steps["publish"])
    cleanup = job("cleanup_realtime", steps["cleanup_realtime"])
    verify = job("verify_merge", steps["verify_merge"])
    compute >> new >> prepare >> archive >> absorb >> views >> publish >> cleanup >> verify
