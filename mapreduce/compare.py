"""Compare the MapReduce result with Spark on the same input, row by row and in time.

  1. Spark computes batch_daily from the same CSV the MapReduce job read, with the SQL of
     us_bearu_monthly/app/sql/batch_daily.sql, and is timed.
  2. The MapReduce output (mapreduce/reducer.py) is read from HDFS.
  3. Every date and column is compared: counts must be equal, averages equal to 1e-6.
  4. If the batch views are in HDFS (k8s/batch-layer.sh), the same dates are also compared
     with /views/batch_daily, computed by Spark from the Parquet master dataset.

The report is a JSON file, written with plain file calls, so --report must be a local path
(/shared/... on the cluster, which is the shared folder on your machine).

Usage (on the cluster, see k8s/mapreduce.sh):
  python -m mapreduce.compare --input hdfs://.../mr/input/flights_csv --mr-output hdfs://.../mr/output/batch_daily \
      --views hdfs://.../views --mr-seconds 412 --report /shared/mr/compare.json
"""

import argparse
import json
import logging
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from batch import fs
from us_bearu_monthly.app import serving_layer

logger = logging.getLogger(__name__)

INPUT_SCHEMA = (
    "FlightDate date, Reporting_Airline string, Origin string, Dest string, Cancelled double, "
    "Diverted double, DepDel15 double, DepDelay double, CancellationCode string"
)
MR_SCHEMA = (
    "flight_date date, flights long, cancelled long, diverted long, departures long, dep_delayed15 long, "
    "avg_dep_delay_minutes double, cancelled_carrier long, cancelled_weather long, cancelled_nas long, "
    "cancelled_security long"
)
COUNTS = ["flights", "cancelled", "diverted", "departures", "dep_delayed15",
          "cancelled_carrier", "cancelled_weather", "cancelled_nas", "cancelled_security"]


def differences(left, right):
    """Rows of a full outer join on flight_date where any column differs."""
    joined = left.alias("a").join(right.alias("b"), "flight_date", "full_outer")
    differs = F.lit(False)
    for column in COUNTS:
        differs = differs | ~F.col(f"a.{column}").eqNullSafe(F.col(f"b.{column}"))
    a, b = F.col("a.avg_dep_delay_minutes"), F.col("b.avg_dep_delay_minutes")
    differs = differs | (a.isNull() != b.isNull()) | (F.abs(a - b) > 1e-6)
    return joined.filter(differs)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Compare MapReduce with Spark")
    parser.add_argument("--input", default=fs.HDFS + "/mr/input/flights_csv")
    parser.add_argument("--mr-output", default=fs.HDFS + "/mr/output/batch_daily")
    parser.add_argument("--views", default=fs.HDFS + "/views", help="Batch views of k8s/batch-layer.sh, if any")
    parser.add_argument("--mr-seconds", type=float, help="Wall time of the MapReduce job, measured by k8s/mapreduce.sh")
    parser.add_argument("--report", default="/shared/mr/compare.json")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("aero-mr-compare")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    spark.read.schema(INPUT_SCHEMA).csv(args.input).createOrReplaceTempView("mr_input")
    sql = serving_layer.render("batch_daily", {"flights": "mr_input"})
    started = time.monotonic()
    spark.sql(sql).write.format("noop").mode("overwrite").save()  # the whole query, nothing collected
    spark_seconds = time.monotonic() - started
    by_spark = spark.sql(sql).cache()

    mr = spark.read.schema(MR_SCHEMA).option("sep", "\t").csv(args.mr_output)
    report = {
        "dates": by_spark.count(),
        "flights": by_spark.agg(F.sum("flights")).first()[0],
        "mapreduce_seconds": args.mr_seconds,
        "spark_seconds_same_csv": round(spark_seconds, 1),
        "dates_differing_mapreduce_vs_spark": differences(mr, by_spark).count(),
    }

    views_daily = fs.join(args.views, "batch_daily")
    if fs.exists(spark, views_daily):
        dates = by_spark.select("flight_date")
        view = spark.read.parquet(views_daily).join(dates, "flight_date")
        report["dates_differing_mapreduce_vs_batch_view"] = differences(mr, view).count()

    for key, value in report.items():
        logger.info("%s: %s", key, value)
    os.makedirs(os.path.dirname(args.report), exist_ok=True)
    with open(args.report, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    spark.stop()


if __name__ == "__main__":
    main()
