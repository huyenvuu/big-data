"""Windowed statistics over the flight stream, with Spark Structured Streaming.

For each departure airport: one-hour tumbling windows. For each airline: three-hour
windows sliding every hour. Airport windows far above the airport's usual level (from
the batch layer) are written out as alerts.

Event time is when the departure happened, or the scheduled time of a cancelled flight.
The watermark says how late a message may be: later ones are dropped and counted.
Repeated messages about one departure are counted once.

A window is written when the watermark passes its end. Each micro-batch writes its own
folder and overwrites it if Spark runs the batch again after a failure, so a restart from
the checkpoint does not duplicate results. With --cassandra the same rows also go to the
tables of streaming/cassandra_schema.cql, where writing a window again replaces it.
With --elasticsearch they go to the indices of streaming/es_sink.py, for Kibana, also by key.

Usage:
  python -m streaming.window_stats --topic aviation.replay --output /out/stream \
      --baseline /out/serving/batch_route
Needs the package org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4, for --cassandra
com.datastax.spark:spark-cassandra-connector-assembly_2.12:3.5.1, and for --elasticsearch
org.elasticsearch:elasticsearch-spark-30_2.12:8.19.25.
"""

import argparse
import json
import logging
import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from aviation_stack.flight_schema import load_us_airports, parse_events
from streaming.es_sink import WINDOW_INDEX, to_elasticsearch
from streaming.replay import MARKER, TOPIC

logger = logging.getLogger(__name__)

WATERMARK = "30 minutes"
AIRPORT_WINDOW = "1 hour"
AIRLINE_WINDOW, AIRLINE_SLIDE = "3 hours", "1 hour"
# An alert needs enough flights, and a rate this far above the airport's usual one
ALERT_MIN_FLIGHTS = 10
ALERT_DELAY_EXCESS = 0.25
ALERT_CANCEL_EXCESS = 0.10
# Identifies one departure across repeated messages
FLIGHT_KEY = ["flight_date", "flight", "origin", "scheduled"]
KEYSPACE = "aero"  # in Cassandra, see cassandra_schema.cql


def departures(events: DataFrame, airports) -> DataFrame:
    """Finished departures and cancellations of US domestic flights, one row per message."""
    domestic = airports + [MARKER]
    cancelled = F.col("flight_status") == "cancelled"
    return (
        events.filter(F.col("departure.iata").isin(domestic) & F.col("arrival.iata").isin(domestic))
        # A codeshare is the same aircraft sold under another flight number
        .filter(F.col("flight.codeshared").isNull())
        # A flight that has not left yet has nothing to count
        .filter(cancelled | F.col("departure.actual").isNotNull())
        .select(
            "flight_date",
            F.col("flight.iata").alias("flight"),
            F.col("airline.iata").alias("airline"),
            F.col("departure.iata").alias("origin"),
            F.col("departure.scheduled").alias("scheduled"),
            F.col("departure.delay").alias("delay"),
            cancelled.cast("int").alias("cancelled"),
            F.to_timestamp(F.coalesce("departure.actual", "departure.scheduled")).alias("event_time"),
        )
        .filter(F.col("event_time").isNotNull())
    )


def deduplicated(flights: DataFrame, watermark=WATERMARK) -> DataFrame:
    """Apply the watermark, then keep the first message about each departure."""
    return flights.withWatermark("event_time", watermark).dropDuplicatesWithinWatermark(FLIGHT_KEY)


def window_counts(flights: DataFrame, key, length, slide=None) -> DataFrame:
    departed = F.col("cancelled") == 0
    delayed = departed & (F.coalesce(F.col("delay"), F.lit(0)) >= 15)
    return (
        flights.groupBy(F.window("event_time", length, slide).alias("w"), key)
        .agg(
            F.count("*").alias("flights"),
            F.sum("cancelled").alias("cancelled"),
            F.sum(departed.cast("int")).alias("departures"),
            F.sum(delayed.cast("int")).alias("delayed15"),
            F.avg(F.when(departed, F.col("delay"))).alias("avg_delay_minutes"),
            F.max(F.when(departed, F.col("delay"))).alias("max_delay_minutes"),
        )
        .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "*")
        .drop("w")
        .withColumn("delay15_rate", F.when(F.col("departures") > 0, F.col("delayed15") / F.col("departures")))
        .withColumn("cancel_rate", F.col("cancelled") / F.col("flights"))
    )


def airport_windows(flights):
    return window_counts(flights, "origin", AIRPORT_WINDOW)


def airline_windows(flights):
    return window_counts(flights, "airline", AIRLINE_WINDOW, AIRLINE_SLIDE)


def airport_baseline(routes: DataFrame) -> DataFrame:
    """Usual rates of each airport, from the batch layer's route view."""
    return routes.groupBy("origin").agg(
        (F.sum(F.col("dep_delay15_rate") * F.col("flights"))
         / F.sum(F.when(F.col("dep_delay15_rate").isNotNull(), F.col("flights")))).alias("usual_delay15_rate"),
        (F.sum(F.col("cancel_rate") * F.col("flights")) / F.sum("flights")).alias("usual_cancel_rate"),
    )


def alerts(windows: DataFrame, baseline: DataFrame) -> DataFrame:
    delay_excess = F.col("delay15_rate") - F.col("usual_delay15_rate")
    cancel_excess = F.col("cancel_rate") - F.col("usual_cancel_rate")
    return (
        windows.join(F.broadcast(baseline), "origin")
        .filter(F.col("flights") >= ALERT_MIN_FLIGHTS)
        .filter((delay_excess >= ALERT_DELAY_EXCESS) | (cancel_excess >= ALERT_CANCEL_EXCESS))
    )


def to_cassandra(rows: DataFrame, table):
    rows.write.format("org.apache.spark.sql.cassandra").options(keyspace=KEYSPACE, table=table).mode("append").save()


def to_search(rows: DataFrame, name, address):
    """The rows of one query to its Elasticsearch index, without the replay's end marker, which is not a place."""
    key = "airline" if name == "airline_windows" else "origin"
    to_elasticsearch(rows.filter(F.col(key) != MARKER), WINDOW_INDEX[name], address)


def batch_writer(output, name, baseline=None, cassandra=False, elasticsearch=None):
    """foreachBatch sink: one folder per micro-batch, overwritten if the batch is repeated.

    With cassandra, the rows also go to the table of the same name; with elasticsearch
    (host:port), to the index of that query.
    """

    def write(rows, batch_id):
        rows.persist()
        if not rows.isEmpty():
            folder = f"batch_id={batch_id:08d}"
            rows.coalesce(1).write.mode("overwrite").parquet(os.path.join(output, name, folder))
            if cassandra:
                to_cassandra(rows, name)
            if elasticsearch:
                to_search(rows, name, elasticsearch)
            if baseline is not None:
                found = alerts(rows, baseline)
                if not found.isEmpty():
                    found.coalesce(1).write.mode("overwrite").parquet(os.path.join(output, "alerts", folder))
                    if cassandra:
                        to_cassandra(found, "alerts")
                    if elasticsearch:
                        to_search(found, "alerts", elasticsearch)
        rows.unpersist()

    return write


def start_queries(flights, output, checkpoint, baseline=None, trigger=None, cassandra=False, elasticsearch=None):
    """Start both windowed queries. trigger is the keyword arguments of DataStreamWriter.trigger."""
    queries = []
    for name, build, usual in (("airport_windows", airport_windows, baseline), ("airline_windows", airline_windows, None)):
        writer = (
            build(flights).writeStream.queryName(name).outputMode("append")
            .foreachBatch(batch_writer(output, name, usual, cassandra, elasticsearch))
            .option("checkpointLocation", os.path.join(checkpoint, name))
        )
        if trigger:
            writer = writer.trigger(**trigger)
        queries.append(writer.start())
    return queries


def summary(progress):
    """The figures of one micro-batch worth keeping."""
    state = progress.get("stateOperators", [])
    return {
        "query": progress["name"],
        "batch_id": progress["batchId"],
        "time": progress["timestamp"],
        "input_rows": progress["numInputRows"],
        "rows_per_second": progress.get("processedRowsPerSecond"),
        "batch_ms": progress.get("durationMs", {}).get("triggerExecution"),
        "watermark": progress.get("eventTime", {}).get("watermark"),
        "state_rows": sum(s["numRowsTotal"] for s in state),
        "dropped_late": sum(s["numRowsDroppedByWatermark"] for s in state),
        "dropped_duplicates": sum(s.get("customMetrics", {}).get("numDroppedDuplicateRows", 0) for s in state),
    }


def follow(queries, log_path, duration=0):
    """Record the progress of every micro-batch until the queries end or the time is up."""
    seen = set()
    started = time.monotonic()
    with open(log_path, "a", encoding="utf-8") as log:
        while True:
            running = any(q.isActive for q in queries)
            for query in queries:
                for progress in query.recentProgress:
                    key = (progress["name"], progress["runId"], progress["batchId"], progress["timestamp"])
                    if key in seen:
                        continue
                    seen.add(key)
                    row = summary(progress)
                    if row["input_rows"]:
                        logger.info(
                            "%(query)s batch %(batch_id)d: %(input_rows)d rows, watermark %(watermark)s, "
                            "state %(state_rows)d, late %(dropped_late)d, duplicates %(dropped_duplicates)d", row,
                        )
                    log.write(json.dumps(row) + "\n")
            log.flush()
            for query in queries:
                if query.exception():
                    raise query.exception()
            if not running or (duration and time.monotonic() - started > duration):
                return
            time.sleep(1)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description="Windowed statistics over the flight stream")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument("--output", required=True)
    parser.add_argument("--checkpoint", help="Default: <output>/checkpoint")
    parser.add_argument("--baseline", help="batch_route folder of the serving layer; enables alerts")
    parser.add_argument("--watermark", default=WATERMARK)
    parser.add_argument("--trigger", default="5 seconds", help="Micro-batch interval")
    parser.add_argument("--max-offsets", type=int, default=0, help="Most messages per micro-batch")
    parser.add_argument("--available-now", action="store_true", help="Process what is in the topic, then stop")
    parser.add_argument("--duration", type=int, default=0, help="Stop after this many seconds")
    parser.add_argument("--cassandra", help="Cassandra host that serves the results as well")
    parser.add_argument("--elasticsearch", help="host:port of an Elasticsearch that serves the results to Kibana")
    args = parser.parse_args()

    builder = (
        SparkSession.builder.appName("aero-window-stats")
        # Timestamps carry the airport's local clock labelled +00:00; keep it as it is
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("AERO_STREAM_PARTITIONS", "8"))
    )
    if args.cassandra:
        builder = builder.config("spark.cassandra.connection.host", args.cassandra)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    os.makedirs(args.output, exist_ok=True)

    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
    )
    if args.max_offsets:
        reader = reader.option("maxOffsetsPerTrigger", args.max_offsets)

    flights = deduplicated(departures(parse_events(reader.load()), load_us_airports()), args.watermark)
    baseline = airport_baseline(spark.read.parquet(args.baseline)).cache() if args.baseline else None
    trigger = {"availableNow": True} if args.available_now else {"processingTime": args.trigger}
    queries = start_queries(
        flights, args.output, args.checkpoint or os.path.join(args.output, "checkpoint"), baseline, trigger,
        bool(args.cassandra), args.elasticsearch,
    )
    follow(queries, os.path.join(args.output, "progress.jsonl"), args.duration)
    for query in queries:
        query.stop()
    spark.stop()


if __name__ == "__main__":
    main()
