"""Measure the batch layer on the cluster, each optimisation against the same query without it.

Every variant runs --warmups times unmeasured and then --runs timed times; results are written
to the noop sink, so the whole query is computed and nothing is collected to the driver.

Suites:
  prepare        write the inputs of the format and layout comparisons to --work
  optimizations  file format, partition layout, join strategy, caching, adaptive execution
  scaling        the daily batch view over the whole history, with the executors given to Spark

Usage (see k8s/benchmark.sh):
  bash k8s/submit.sh bench 2 benchmarks/run.py optimizations --master /data/history --work /shared/bench
"""

import argparse
import json
import os
import statistics
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from us_bearu_monthly.app import serving_layer

FORMAT_YEAR = 2023
LAYOUT_YEARS = (2015, 2024)
RECENT_YEARS = (2022, 2024)


def flights(spark, master):
    return spark.read.parquet(os.path.join(master, "flights"))


def prepare(spark, master, work):
    """Both sides of a comparison are written to the same storage, so only the layout differs."""
    year = flights(spark, master).filter(F.col("Year") == FORMAT_YEAR)
    year.write.mode("overwrite").parquet(os.path.join(work, "year_parquet"))
    year.write.mode("overwrite").option("header", True).csv(os.path.join(work, "year_csv"))

    decade = flights(spark, master).filter(F.col("Year").between(*LAYOUT_YEARS))
    decade.write.mode("overwrite").parquet(os.path.join(work, "layout_flat"))
    decade.repartition("Year", "Month").write.mode("overwrite").partitionBy("Year", "Month").parquet(
        os.path.join(work, "layout_partitioned")
    )
    print("prepared", work)


def by_airline(frame):
    return frame.groupBy("Reporting_Airline").agg(
        F.count("*").alias("flights"), F.avg("DepDelay").alias("delay"), F.avg("Cancelled").alias("cancelled")
    )


def one_month(frame):
    return (
        frame.filter((F.col("Year") == 2024) & (F.col("Month") == 7))
        .groupBy("Origin").agg(F.count("*").alias("flights"), F.avg("DepDel15").alias("delay_rate"))
    )


def routes(spark, master):
    recent = flights(spark, master).filter(F.col("Year").between(*RECENT_YEARS))
    return recent.groupBy("Origin", "Dest").agg(F.avg("DepDelay").alias("usual_delay"))


def against_route_average(spark, master, usual):
    recent = flights(spark, master).filter(F.col("Year").between(*RECENT_YEARS)).select("Origin", "Dest", "DepDelay")
    return (
        recent.join(usual, ["Origin", "Dest"])
        .groupBy("Origin").agg(F.avg(F.col("DepDelay") - F.col("usual_delay")).alias("excess"))
    )


def five_questions(frame):
    """Five aggregations over the same rows, as a dashboard refresh would ask."""
    return [
        frame.groupBy(column).agg(F.count("*"), F.avg("DepDelay"), F.avg("Cancelled"))
        for column in ("Month", "DayOfWeek", "Reporting_Airline", "Origin", "Dest")
    ]


def compute(*frames):
    for frame in frames:
        frame.write.format("noop").mode("overwrite").save()


class Bench:
    def __init__(self, spark, work, runs, warmups, executors):
        self.spark, self.work, self.runs, self.warmups, self.executors = spark, work, runs, warmups, executors

    def measure(self, case, variant, action, settings=None, plan=None, keep_cache=False):
        """Time action() under the given Spark settings; plan is a frame whose plan is kept."""
        settings = settings or {}
        previous = {k: self.spark.conf.get(k) for k in settings}
        for key, value in settings.items():
            self.spark.conf.set(key, value)
        try:
            if plan is not None:
                folder = os.path.join(self.work, "plans")
                os.makedirs(folder, exist_ok=True)
                text = plan()._jdf.queryExecution().explainString(
                    self.spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted")
                )
                with open(os.path.join(folder, f"{case}__{variant}.txt"), "w", encoding="utf-8") as f:
                    f.write(text)
            seconds = []
            for run in range(self.warmups + self.runs):
                if not keep_cache:
                    self.spark.catalog.clearCache()
                self.spark.sparkContext.setJobDescription(f"{case}: {variant}, run {run}")
                started = time.monotonic()
                action()
                if run >= self.warmups:  # the first runs warm up the JVM and the page cache
                    seconds.append(round(time.monotonic() - started, 2))
        finally:
            for key, value in previous.items():
                self.spark.conf.set(key, value)
        row = {
            "case": case, "variant": variant, "executors": self.executors,
            "seconds": seconds, "median_seconds": statistics.median(seconds),
        }
        with open(os.path.join(self.work, "results.jsonl"), "a", encoding="utf-8") as f:
            f.write(json.dumps(row) + "\n")
        print(json.dumps(row), flush=True)


def optimizations(bench, master):
    spark, work = bench.spark, bench.work
    schema = flights(spark, master).schema

    def csv():
        return by_airline(spark.read.schema(schema).option("header", True).csv(os.path.join(work, "year_csv")))

    def parquet():
        return by_airline(spark.read.parquet(os.path.join(work, "year_parquet")))

    bench.measure("1 file format", "before: CSV", lambda: compute(csv()), plan=csv)
    bench.measure("1 file format", "after: Parquet", lambda: compute(parquet()), plan=parquet)

    def flat():
        return one_month(spark.read.parquet(os.path.join(work, "layout_flat")))

    def partitioned():
        return one_month(spark.read.parquet(os.path.join(work, "layout_partitioned")))

    bench.measure("2 partition pruning", "before: unpartitioned", lambda: compute(flat()), plan=flat)
    bench.measure("2 partition pruning", "after: by year and month", lambda: compute(partitioned()), plan=partitioned)
    # Where the time goes: reading the folder listing, or running the query itself
    for label, folder, query in (("unpartitioned", "layout_flat", flat), ("by year and month", "layout_partitioned", partitioned)):
        bench.measure("2 partition pruning", f"diagnosis: listing the files, {label}",
                      lambda folder=folder: spark.read.parquet(os.path.join(work, folder)))
        listed = query()
        bench.measure("2 partition pruning", f"diagnosis: query on listed files, {label}",
                      lambda listed=listed: compute(listed))

    usual_path = os.path.join(work, "route_average")
    routes(spark, master).write.mode("overwrite").parquet(usual_path)

    def sort_merge():
        return against_route_average(spark, master, spark.read.parquet(usual_path))

    def broadcast():
        return against_route_average(spark, master, F.broadcast(spark.read.parquet(usual_path)))

    no_broadcast = {"spark.sql.autoBroadcastJoinThreshold": "-1", "spark.sql.adaptive.enabled": "false"}
    bench.measure("3 join with route table", "before: sort-merge join", lambda: compute(sort_merge()), no_broadcast, sort_merge)
    bench.measure("3 join with route table", "after: broadcast join", lambda: compute(broadcast()), plan=broadcast)

    def recent():
        return flights(spark, master).filter(F.col("Year").between(*RECENT_YEARS)).select(
            "Month", "DayOfWeek", "Reporting_Airline", "Origin", "Dest", "DepDelay", "Cancelled"
        )

    def cached():
        frame = recent().persist(StorageLevel.MEMORY_AND_DISK)
        compute(*five_questions(frame))
        frame.unpersist(blocking=True)

    bench.measure("4 five queries on one subset", "before: read each time", lambda: compute(*five_questions(recent())))
    bench.measure("4 five queries on one subset", "after: cached once", cached)

    def build():
        frame = recent().persist(StorageLevel.MEMORY_AND_DISK)
        compute(frame)
        frame.unpersist(blocking=True)

    bench.measure("4 five queries on one subset", "diagnosis: building the cache", build)
    ready = recent().persist(StorageLevel.MEMORY_AND_DISK)
    compute(ready)
    bench.measure("4 five queries on one subset", "diagnosis: five queries from a built cache",
                  lambda: compute(*five_questions(ready)), keep_cache=True)
    ready.unpersist(blocking=True)

    def route_view():
        flights(spark, master).createOrReplaceTempView("flights")
        return spark.sql(serving_layer.render("batch_route", {"flights": "flights"}))

    bench.measure(
        "5 route view shuffle", "before: 200 partitions, no AQE", lambda: compute(route_view()),
        {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "200"},
    )
    bench.measure(
        "5 route view shuffle", "after: adaptive execution", lambda: compute(route_view()),
        {"spark.sql.adaptive.enabled": "true", "spark.sql.shuffle.partitions": "200"},
    )


def scaling(bench, master):
    def daily():
        flights(bench.spark, master).createOrReplaceTempView("flights")
        return bench.spark.sql(serving_layer.render("batch_daily", {"flights": "flights"}))

    rows = flights(bench.spark, master).count()
    bench.measure("scaling: daily view, whole history", f"{bench.executors} executors", lambda: compute(daily()))
    print("rows", rows)


def main():
    parser = argparse.ArgumentParser(description="Batch layer benchmarks")
    parser.add_argument("suite", choices=["prepare", "optimizations", "scaling"])
    parser.add_argument("--master", required=True)
    parser.add_argument("--work", required=True)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--warmups", type=int, default=2)
    args = parser.parse_args()

    spark = SparkSession.builder.appName(f"aero-bench-{args.suite}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    os.makedirs(args.work, exist_ok=True)
    if args.suite == "prepare":
        prepare(spark, args.master, args.work)
    else:
        executors = spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1
        bench = Bench(spark, args.work, args.runs, args.warmups, executors)
        (optimizations if args.suite == "optimizations" else scaling)(bench, args.master)
    spark.stop()


if __name__ == "__main__":
    main()
