"""Build the serving layer with Spark from local Parquet, using the SQL of us_bearu_monthly/app/sql.

Usage:
  python -m serving.local_serving --master /out/history --speed /out/aviation_flights_us --output /out/serving
  add --watch 30 to refresh the real-time views every 30 seconds
  add --speed-only to reuse the batch views already in --output
"""

import argparse
import logging
import os
import shutil
import time

from pyspark.sql import SparkSession
from batch import fs
from us_bearu_monthly.app import serving_layer

logger = logging.getLogger(__name__)


def build(spark, name, output):
    """Compute one view, save it, and register the saved copy for the views that read it."""
    tables = {n: n for n in ["flights", "speed_events"] + serving_layer.BATCH_VIEWS + serving_layer.SPEED_VIEWS}
    final = fs.join(output, name)
    staging = final + ".tmp"
    spark.sql(serving_layer.render(name, tables)).coalesce(1).write.mode("overwrite").parquet(staging)
    # Swap folders so a reader never sees a half-written view
    # shutil.rmtree(final, ignore_errors=True)
    # os.replace(staging, final)
    fs.replace_dir(spark, staging, final)
    spark.read.parquet(final).createOrReplaceTempView(name)
    logger.info("%s: %d rows", name, spark.table(name).count())


def build_batch(spark, master, output):
    spark.read.parquet(fs.join(master, "flights")).createOrReplaceTempView("flights")
    for name in serving_layer.BATCH_VIEWS:
        build(spark, name, output)


def load_batch(spark, output):
    for name in serving_layer.BATCH_VIEWS:
        spark.read.parquet(fs.join(output, name)).createOrReplaceTempView(name)


def build_speed(spark, speed, output):
    if not fs.exists(spark, speed):
        logger.warning("No speed layer data in %s yet", speed)
        return False
    spark.read.parquet(speed).createOrReplaceTempView("speed_events")
    for name in serving_layer.SPEED_VIEWS:
        build(spark, name, output)
    return True


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Build the serving layer locally")
    parser.add_argument("--master", help="Master dataset folder (needed unless --speed-only)")
    parser.add_argument("--speed", required=True, help="Parquet folder written by the speed layer")
    parser.add_argument("--output", required=True)
    parser.add_argument("--speed-only", action="store_true")
    parser.add_argument("--watch", type=int, default=0, help="Seconds between real-time refreshes")
    args = parser.parse_args()
    if not args.speed_only and not args.master:
        parser.error("--master is required unless --speed-only is set")

    spark = (
        SparkSession.builder.appName("aero-serving")
        .config("spark.sql.shuffle.partitions", "24")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    fs.makedirs(spark, args.output, exist_ok=True)

    if args.speed_only:
        load_batch(spark, args.output)
    else:
        build_batch(spark, args.master, args.output)
    build_speed(spark, args.speed, args.output)

    while args.watch:
        time.sleep(args.watch)
        try:
            spark.catalog.clearCache()
            load_batch(spark, args.output)
            build_speed(spark, args.speed, args.output)
        except Exception:
            logger.exception("Refresh failed, trying again")
    spark.stop()


if __name__ == "__main__":
    main()
