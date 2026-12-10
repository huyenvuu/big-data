"""Check the streaming results against a batch computation over the same flights.

With no late messages the two must agree window by window. With late messages, the
flights missing from the stream must be exactly those the watermark dropped.

Usage:
  python -m streaming.verify --master /out/history --start 2024-07-19 --end 2024-07-20 --output /out/stream
"""

import argparse
import datetime as dt
import json
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from aviation_stack.flight_schema import load_us_airports, parse_events
from streaming import es_sink, window_stats
from streaming.replay import MARKER, read_events

COUNTS = ["flights", "cancelled", "departures", "delayed15"]


def expected_windows(spark, messages, build=window_stats.airport_windows):
    """The windows of these messages, computed in one batch without a watermark."""
    lines = [(json.dumps(m),) for m in messages]
    records = spark.createDataFrame(lines, "value string").withColumn("timestamp", F.current_timestamp())
    flights = window_stats.departures(parse_events(records), load_us_airports())
    return build(flights.dropDuplicates(window_stats.FLIGHT_KEY))


def compare(expected, actual, group="origin"):
    """Compare two sets of windows. Returns the totals of each side and the differences."""
    key = ["window_start", group]
    left = expected.filter(F.col(group) != MARKER).select(*key, *[F.col(c).alias(f"batch_{c}") for c in COUNTS])
    right = actual.filter(F.col(group) != MARKER).select(*key, *[F.col(c).alias(f"stream_{c}") for c in COUNTS])
    both = left.join(right, key, "full").fillna(0)
    differs = F.lit(False)
    for c in COUNTS:
        differs = differs | (F.col(f"batch_{c}") != F.col(f"stream_{c}"))
    row = both.agg(
        F.count("*").alias("windows"),
        F.sum(differs.cast("int")).alias("windows_that_differ"),
        F.sum("batch_flights").alias("batch_flights"),
        F.sum("stream_flights").alias("stream_flights"),
        # More in the stream than in the batch would mean something was counted twice
        F.sum((F.col("stream_flights") > F.col("batch_flights")).cast("int")).alias("windows_over_counted"),
    ).first()
    return row.asDict()


def main():
    parser = argparse.ArgumentParser(description="Compare streaming windows with a batch computation")
    parser.add_argument("--master", required=True)
    parser.add_argument("--start", required=True, type=dt.date.fromisoformat)
    parser.add_argument("--end", type=dt.date.fromisoformat)
    parser.add_argument("--output", required=True, help="--output of streaming.window_stats")
    parser.add_argument("--cassandra", help="Cassandra host to check as well")
    parser.add_argument("--elasticsearch", help="host:port of the Elasticsearch to check as well")
    args = parser.parse_args()

    builder = (
        SparkSession.builder.appName("aero-verify-stream")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "24")
    )
    if args.cassandra:
        builder = builder.config("spark.cassandra.connection.host", args.cassandra)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    messages = [m for _, m in read_events(args.master, args.start, args.end or args.start)]
    actual = spark.read.parquet(os.path.join(args.output, "airport_windows"))
    airports = expected_windows(spark, messages)
    result = compare(airports, actual)
    result["missing_flights"] = result["batch_flights"] - result["stream_flights"]
    # Sliding windows hold each flight three times, so these totals are larger
    airlines = expected_windows(spark, messages, window_stats.airline_windows)
    result["airline_windows"] = compare(
        airlines, spark.read.parquet(os.path.join(args.output, "airline_windows")), group="airline"
    )
    if args.cassandra:
        def stored(table):
            options = {"keyspace": window_stats.KEYSPACE, "table": table}
            return spark.read.format("org.apache.spark.sql.cassandra").options(**options).load()

        result["cassandra"] = {
            "airport_windows": compare(airports, stored("airport_windows")),
            "airline_windows": compare(airlines, stored("airline_windows"), group="airline"),
        }
    if args.elasticsearch:
        def searched(name):
            return es_sink.from_elasticsearch(spark, es_sink.WINDOW_INDEX[name], args.elasticsearch)

        result["elasticsearch"] = {
            "airport_windows": compare(airports, searched("airport_windows")),
            "airline_windows": compare(airlines, searched("airline_windows"), group="airline"),
        }

    dropped = 0
    with open(os.path.join(args.output, "progress.jsonl"), encoding="utf-8") as f:
        for line in f:
            row = json.loads(line)
            if row["query"] == "airport_windows":
                dropped += row["dropped_late"]
    result["dropped_late_by_watermark"] = dropped
    with open(os.path.join(args.output, "verification.json"), "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2)
    print(json.dumps(result, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
