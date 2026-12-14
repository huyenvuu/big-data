"""Replay BTS days into Kafka (aviation.replay), as the speed layer's source.

Manual: Trigger DAG w/ config. A retry resumes after the last day closed on every partition
(streaming/replay.py) and skips every message the topic already holds of a day a partition has not
closed. Killed before any close (E5b, 60,000 of 121,115 sent) it repeated none, where E5 repeated
61,242; killed after two days had closed (E5c, 130,000 of 192,283) it repeated none, where the code
before it repeated 38,275. The audit fails the run on a repeated id or close, a message after its
day's close, or a topic that grew by other than what the last attempt sent.
"""
import datetime as dt

from airflow.sdk import DAG, Param

import aero_jobs as jobs
from aero_common import DEFAULT_ARGS, job

with DAG(
    "aero_replay",
    schedule=None,
    start_date=dt.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,  # two replays into one topic would interleave their days
    is_paused_upon_creation=False,
    default_args={**DEFAULT_ARGS, "retries": 1},
    params={
        "master": Param(jobs.REPLAY_MASTER, type="string", description="Month Parquet folder: the holdout, days after the master"),
        "start": Param(jobs.REPLAY_START, type="string", format="date"),
        "end": Param("", type="string", description="YYYY-MM-DD; empty for the start day only"),
        "speed": Param(1440, type="number", description="Event time per wall-clock time; 1440 = a day per minute"),
        "fast_until": Param("", type="string", description="YYYY-MM-DD: send days up to it unpaced; empty for none"),
        "late_fraction": Param(0.0, type="number", minimum=0, maximum=1),
        "duplicate_fraction": Param(0.0, type="number", minimum=0, maximum=1),
        "seed": Param(42, type="integer"),
    },
    tags=["aero", "tv1", "speed"],
    doc_md=__doc__,
):
    replay = job("replay", jobs.python_command("streaming.replay", jobs.replay_args()),
                 avoid_zone="zone-c", execution_timeout=dt.timedelta(hours=6))
    audit = job("audit", jobs.python_command("benchmarks.kafka.audit", [
        "--bootstrap", jobs.BOOTSTRAP, "--progress", "/shared/stream/replay.json", "--strict"]),
        execution_timeout=dt.timedelta(minutes=30))  # a hung read must not hold max_active_runs
    replay >> audit
