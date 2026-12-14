import os
import sys
import time

import pytest

# PySpark turns timestamps into Python datetimes in the machine's time zone; the tests expect UTC
os.environ["TZ"] = "UTC"
time.tzset()

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIXTURES = os.path.join(ROOT, "tests", "fixtures")
# The repository root, the speed layer scripts (run from their own folder) and the API package "app"
for path in (ROOT, os.path.join(ROOT, "aviation_stack"), os.path.join(ROOT, "us_bearu_monthly")):
    if path not in sys.path:
        sys.path.insert(0, path)

# collect() turns Spark timestamps into Python datetimes in the process's local zone, so on a
# machine at UTC+7 a 08:00 window comes back as 15:00. Run the tests at UTC, as CI does.
os.environ["TZ"] = "UTC"
time.tzset()

# Spark workers must run the same Python as the tests
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("aero-tests")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .getOrCreate()
    )
    yield session
    session.stop()
