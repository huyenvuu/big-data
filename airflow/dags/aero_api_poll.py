"""One AviationStack request every 8 hours into Kafka (aviation.api): 93 scheduled requests (31 days x 3)
of the free plan's 100 a month; a manual trigger spends one more. Exit code 3 (quota used up) marks the
run skipped, not failed; the next slot tries again. Needs the Secret aero/aviationstack-api (k8s/airflow.sh up copies it from .env);
without it the run fails at once with "Missing environment variable: AVIATIONSTACK_API_KEY".
"""
import datetime as dt

from airflow.sdk import DAG

import aero_jobs as jobs
from aero_common import API_KEY, DEFAULT_ARGS, job

with DAG(
    "aero_api_poll",
    schedule="0 */8 * * *",
    start_date=dt.datetime(2026, 1, 1),
    catchup=False,           # a missed slot is not worth a request of the quota
    max_active_runs=1,
    is_paused_upon_creation=True,  # unpause once the key is in place
    default_args=DEFAULT_ARGS,     # no retries: each retry is another request
    tags=["aero", "tv1", "speed"],
    doc_md=__doc__,
):
    job("poll", jobs.python_command("aviation_stack.kafka_producer", [
        "--once", "--bootstrap", jobs.BOOTSTRAP, "--topic", "aviation.api"]),
        env=[API_KEY], avoid_zone="zone-c", pool="aviationstack_quota", skip_on_exit_code=3,
        execution_timeout=dt.timedelta(minutes=5))
