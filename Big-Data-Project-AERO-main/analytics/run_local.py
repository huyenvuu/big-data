"""Run flight_analytics.py on the local master dataset, with Spark SQL standing in for BigQuery.

Usage: python -m analytics.run_local --master /out/history --end-year 2024 --output /out/analytics_full
"""

import argparse
import os

from pyspark.sql import SparkSession

from analytics import flight_analytics


# flight_analytics logs a failed query and carries on, so failures are collected here
_failed = []


class _Result:
    def __init__(self, spark, sql):
        self.spark, self.sql = spark, sql

    def to_dataframe(self):
        try:
            return self.spark.sql(self.sql).toPandas()
        except Exception:
            _failed.append(" ".join(self.sql.split())[:80])
            raise


def main():
    parser = argparse.ArgumentParser(description="Analytics on the local master dataset")
    parser.add_argument("--master", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--end-year", type=int, default=None, help="Leave out later years")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("aero-analytics")
        .config("spark.sql.shuffle.partitions", "48")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    flights = spark.read.parquet(os.path.join(args.master, "flights"))
    if args.end_year:
        flights = flights.filter(flights.Year <= args.end_year)
    flights.createOrReplaceTempView("flights_raw")

    class LocalClient:
        def __init__(self, project=None):
            pass

        def query(self, sql):
            return _Result(spark, sql.replace("`local.local.flights_raw`", "flights_raw"))

    flight_analytics.bigquery.Client = LocalClient
    analytics = flight_analytics.FlightAnalytics("local", "local", "flights_raw")
    analytics.generate_all_visualizations(output_dir=args.output)
    spark.stop()
    if _failed:
        raise SystemExit(f"{len(_failed)} queries failed, their results are incomplete: {_failed}")


if __name__ == "__main__":
    main()
