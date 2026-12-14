"""Merge the archiver's small files into one Parquet file per day: the master copy of the stream.

The archiver writes a few files per micro-batch, so a day of messages ends up in hundreds
of files far smaller than an HDFS block (128 MB). Every file costs the NameNode memory and
every reader a listing and an open, the small-files problem measured in docs/cluster/README.md.

This job reads the archived days, drops what Kafka delivered twice (same topic, partition and
offset), parses the flight fields the batch layer needs and writes each day once to
<master>/dt=YYYY-MM-DD. A day is replaced as a whole, so running the job again is safe.
The raw folder is left untouched: it stays the record of what arrived.

Usage (on the cluster, see k8s/archiver.sh):
  python -m batch.compact_raw --raw hdfs://.../raw/aviation/aviation.replay \
      --master hdfs://.../master/aviation [--days 2026-12-09 2026-12-10 | --all]

dt is the day a message reached Kafka (not the flight's date): replayed 2024 flights archived
today are in dt=<today>.
"""

import argparse
import datetime as dt
import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from aviation_stack.flight_schema import FLIGHT_SCHEMA
from batch import fs

logger = logging.getLogger(__name__)


def compact(raw):
    """One row per distinct Kafka message, with the flight fields as columns."""
    flight = F.from_json("value", FLIGHT_SCHEMA)
    return (
        raw.dropDuplicates(["topic", "partition", "offset"])
        .withColumn("f", flight)
        .select(
            "dt",
            F.col("f.flight_date").alias("flight_date"),
            F.col("f.flight_status").alias("flight_status"),
            F.col("f.airline.iata").alias("airline"),
            F.col("f.flight.iata").alias("flight"),
            F.col("f.flight.codeshared").isNotNull().alias("codeshare"),
            F.col("f.departure.iata").alias("origin"),
            F.col("f.arrival.iata").alias("dest"),
            F.col("f.departure.scheduled").alias("dep_scheduled"),
            F.col("f.departure.actual").alias("dep_actual"),
            F.col("f.departure.delay").alias("dep_delay"),
            F.col("f.arrival.delay").alias("arr_delay"),
            "kafka_time",
            "topic",
            "partition",
            "offset",
            "value",  # the raw message stays next to the parsed columns
        )
    )


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Compact archived Kafka messages, one file per day")
    parser.add_argument("--raw", required=True, help="Folder written by batch.archiver for one topic")
    parser.add_argument("--master", default=fs.HDFS + "/master/aviation")
    parser.add_argument("--days", nargs="*", help="YYYY-MM-DD; default: every archived day before today")
    parser.add_argument("--all", action="store_true", help="Every archived day, today included (for a demo)")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("aero-compact-raw")
        .config("spark.sql.session.timeZone", "UTC")
        # Overwrite only the days written by this run, not the whole master folder
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    if not fs.exists(spark, args.raw):
        logger.warning("Nothing archived in %s yet", args.raw)
        spark.stop()
        return

    # Reading the folder through its _spark_metadata log sees only finished micro-batches
    raw = spark.read.parquet(args.raw)
    today = dt.date.today().isoformat()
    # A day still being archived is left for the next run, unless --all asks for it now
    archived = [str(r["dt"]) for r in raw.select("dt").distinct().collect()]
    days = args.days or [d for d in archived if args.all or d < today]
    if not days:
        logger.info("No finished day to compact")
        spark.stop()
        return

    selected = raw.filter(F.col("dt").cast("string").isin([str(d) for d in days]))
    # All rows of a day in one task, so each day is written as exactly one file
    result = compact(selected).repartition("dt")
    result.write.mode("overwrite").partitionBy("dt").parquet(args.master)
    logger.info("Compacted %d days into %s: %s", len(days), args.master, sorted(str(d) for d in days))
    spark.stop()


if __name__ == "__main__":
    main()
