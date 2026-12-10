"""Score every flight of the stream with the delay model, with Spark Structured Streaming.

Reads the same messages as streaming/window_stats.py: US domestic flights, codeshares left out, and a
departure that arrives twice is scored once (same watermark and key as the windowed job).

The Spark model of ml.delay_prediction (<model>/model) scores features built as in training: the
calendar and the scheduled hours come from the message, the rest from the lookup tables of
<model>/portable. A flight of year Y uses the tables made from the three years before Y
(portable/by_year/Y), else the latest earlier set, else the oldest one, so replayed history is not
scored with tables that already know how it ended.

Each micro-batch writes <output>/predictions/batch_id=NNNNNNNN, overwritten if Spark repeats the
batch. With --elasticsearch the rows also go to the index aero-delay-predictions, where scoring a
flight again replaces its document.

Usage:
  python -m ml.score_stream --topic aviation.replay --model /out/delay_model --output /out/stream
Needs the package org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4, and for --elasticsearch
org.elasticsearch:elasticsearch-spark-30_2.12.
"""

import argparse
import glob
import json
import logging
import os
from functools import reduce

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from aviation_stack.flight_schema import load_us_airports, parse_events
from ml.delay_prediction import HISTORY_KEYS
from streaming import es_sink, window_stats
from streaming.replay import TOPIC

logger = logging.getLogger(__name__)

INDEX = "aero-delay-predictions"
HOURS = ("dep_hour", "arr_hour")  # integer keys; every other key is text
# Large enough that a broadcast would not pay off
NOT_BROADCAST = {"flight_rate"}


def flights(events: DataFrame, airports) -> DataFrame:
    """One row per message about a scheduled US domestic flight, with what scoring needs."""
    return (
        events.filter(F.col("departure.iata").isin(airports) & F.col("arrival.iata").isin(airports))
        .filter(F.col("flight.codeshared").isNull())
        .select(
            "flight_date",
            F.col("flight.iata").alias("flight"),
            F.col("airline.iata").alias("airline"),
            F.col("flight.number").alias("number"),
            F.col("departure.iata").alias("origin"),
            F.col("arrival.iata").alias("dest"),
            F.col("departure.scheduled").alias("scheduled"),
            F.col("arrival.scheduled").alias("arrival_scheduled"),
            F.col("arrival.delay").alias("arrival_delay"),
            # As in window_stats, so a repeated message falls in the same place
            F.to_timestamp(F.coalesce("departure.actual", "departure.scheduled")).alias("event_time"),
        )
        .filter(F.col("event_time").isNotNull() & F.col("flight_date").isNotNull())
        .filter(F.to_timestamp("scheduled").isNotNull())
    )


class Lookups:
    """The lookup tables of a portable model as Spark frames, one set per target year, built on first use."""

    def __init__(self, folder):
        sets = sorted(glob.glob(os.path.join(folder, "by_year", "*", "set.json")))
        self.folders = {}
        for path in sets:
            with open(path, encoding="utf-8") as f:
                about = json.load(f)
            self.folders[about["target_year"]] = (os.path.dirname(path), about["overall_rate"])
        if not self.folders:  # a folder exported without by_year: its own tables only
            with open(os.path.join(folder, "model.json"), encoding="utf-8") as f:
                about = json.load(f)
            self.folders[about["target_year"]] = (folder, about["overall_rate"])
        self.loaded = {}

    def choose(self, year):
        earlier = [y for y in self.folders if y <= year]
        return max(earlier) if earlier else min(self.folders)

    def tables(self, spark, target_year):
        if target_year not in self.loaded:
            folder, overall = self.folders[target_year]

            def read(name, keys, values):
                """Read by Spark, not pandas: flight_rate has some 450,000 rows and the driver may be small."""
                columns = [f"{k} {'int' if k in HOURS else 'string'}" for k in keys] + [f"{v} double" for v in values]
                return spark.read.csv(os.path.join(folder, name), header=True, schema=", ".join(columns)).cache()

            history = {name: read(f"history/{name}.csv", keys, [name]) for name, keys in HISTORY_KEYS.items()}
            routes = read("routes.csv", ["Origin", "Dest"], ["Distance", "CRSElapsedTime"])
            origin_hour = read("origin_hour.csv", ["Origin", "dep_hour"], ["origin_hour_departures"])
            dest_hour = read("dest_hour.csv", ["Dest", "arr_hour"], ["dest_hour_arrivals"])
            self.loaded[target_year] = (overall, history, routes, origin_hour, dest_hour)
        return self.loaded[target_year]


def features(rows: DataFrame, tables) -> DataFrame:
    """The model's inputs, as ml.delay_prediction builds them and ml.portable reads them."""
    overall, history, routes, origin_hour, dest_hour = tables
    day = F.to_date("flight_date")
    departure, arrival = F.to_timestamp("scheduled"), F.to_timestamp("arrival_scheduled")
    rows = (
        rows.withColumn("Month", F.month(day))
        .withColumn("DayOfWeek", (F.dayofweek(day) + 5) % 7 + 1)  # BTS: 1 is Monday, Spark: 1 is Sunday
        .withColumn("dep_hour", F.hour(departure))
        .withColumn("arr_hour", F.coalesce(F.hour(arrival), F.hour(departure)))
        .withColumn("Reporting_Airline", F.col("airline"))
        .withColumn("Flight_Number_Reporting_Airline", F.col("number"))
        .withColumn("Origin", F.col("origin"))
        .withColumn("Dest", F.col("dest"))
    )
    for name, keys in HISTORY_KEYS.items():
        table = history[name] if name in NOT_BROADCAST else F.broadcast(history[name])
        rows = rows.join(table, keys, "left").fillna(overall, subset=[name])
    return (
        rows.join(F.broadcast(routes), ["Origin", "Dest"], "left")
        .join(F.broadcast(origin_hour), ["Origin", "dep_hour"], "left")
        .join(F.broadcast(dest_hour), ["Dest", "arr_hour"], "left")
        .fillna(0.0, subset=["Distance", "CRSElapsedTime", "origin_hour_departures", "dest_hour_arrivals"])
    )


def score(rows: DataFrame, lookups: Lookups, model: PipelineModel, about) -> DataFrame:
    """Predictions for a static frame of flights(), in the columns of the predictions folder."""
    year = F.year(F.to_date("flight_date"))
    years = [r[0] for r in rows.select(year).distinct().collect()]
    groups = {}
    for y in years:
        groups.setdefault(lookups.choose(y), []).append(y)
    parts = [features(rows.filter(year.isin(ys)), lookups.tables(rows.sparkSession, target))
             for target, ys in sorted(groups.items())]
    frame = reduce(DataFrame.unionByName, parts)
    p = vector_to_array("probability")[1]
    return model.transform(frame).select(
        F.to_date("flight_date").alias("flight_date"),
        "flight",
        "airline",
        "origin",
        "dest",
        F.to_timestamp("scheduled").alias("scheduled_departure"),
        p.alias("delay_probability"),
        (p >= F.lit(about["threshold"])).cast("int").alias("predicted_delayed"),
        F.col("arrival_delay").cast("int").alias("arrival_delay_minutes"),
        F.lit(about["best_model"]).alias("model"),
        F.lit(about["version"]).alias("model_version"),
        F.current_timestamp().alias("scored_at"),
    )


def load_model(folder):
    """The Spark model, its lookup tables, and what the predictions record about it."""
    with open(os.path.join(folder, "run_info.json"), encoding="utf-8") as f:
        info = json.load(f)
    about = {"best_model": info["best_model"], "threshold": info["threshold"], "version": info.get("version", "unknown")}
    return PipelineModel.load(os.path.join(folder, "model")), Lookups(os.path.join(folder, "portable")), about


def batch_writer(output, model, lookups, about, elasticsearch=None):
    """foreachBatch sink: one folder per micro-batch, overwritten if the batch is repeated."""

    def write(rows, batch_id):
        rows.persist()
        if not rows.isEmpty():
            scored = score(rows, lookups, model, about).persist()
            scored.coalesce(1).write.mode("overwrite").parquet(
                os.path.join(output, "predictions", f"batch_id={batch_id:08d}"))
            if elasticsearch:
                es_sink.to_elasticsearch(scored, INDEX, elasticsearch)
            scored.unpersist()
        rows.unpersist()

    return write


def start_query(flights_df, output, checkpoint, model, lookups, about, trigger=None, elasticsearch=None):
    writer = (
        flights_df.writeStream.queryName("delay_predictions").outputMode("append")
        .foreachBatch(batch_writer(output, model, lookups, about, elasticsearch))
        .option("checkpointLocation", os.path.join(checkpoint, "delay_predictions"))
    )
    if trigger:
        writer = writer.trigger(**trigger)
    return writer.start()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description="Score the flights of the stream with the delay model")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument("--model", required=True, help="Output folder of ml.delay_prediction")
    parser.add_argument("--output", required=True)
    parser.add_argument("--checkpoint", help="Default: <output>/checkpoint")
    parser.add_argument("--watermark", default=window_stats.WATERMARK)
    parser.add_argument("--trigger", default="5 seconds", help="Micro-batch interval")
    parser.add_argument("--max-offsets", type=int, default=0, help="Most messages per micro-batch")
    parser.add_argument("--available-now", action="store_true", help="Process what is in the topic, then stop")
    parser.add_argument("--duration", type=int, default=0, help="Stop after this many seconds")
    parser.add_argument("--elasticsearch", help="host:port of the Elasticsearch that serves the predictions too")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("aero-score-stream")
        # Timestamps carry the airport's local clock labelled +00:00; keep it as it is
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("AERO_STREAM_PARTITIONS", "8"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    os.makedirs(args.output, exist_ok=True)
    model, lookups, about = load_model(args.model)
    logger.info("Model %s, version %s, tables for %s", about["best_model"], about["version"], sorted(lookups.folders))

    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
    )
    if args.max_offsets:
        reader = reader.option("maxOffsetsPerTrigger", args.max_offsets)

    scheduled = window_stats.deduplicated(flights(parse_events(reader.load()), load_us_airports()), args.watermark)
    trigger = {"availableNow": True} if args.available_now else {"processingTime": args.trigger}
    query = start_query(scheduled, args.output, args.checkpoint or os.path.join(args.output, "checkpoint"),
                        model, lookups, about, trigger, args.elasticsearch)
    window_stats.follow([query], os.path.join(args.output, "score_progress.jsonl"), args.duration)
    query.stop()
    spark.stop()


if __name__ == "__main__":
    main()
