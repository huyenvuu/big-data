"""Score every flight of the stream with the delay model, with Spark Structured Streaming.

Reads the same messages as streaming/window_stats.py: US domestic flights, codeshares left out, and a
departure that arrives twice is scored once (same watermark and key as the windowed job).

The Spark model of ml.delay_prediction (<model>/model) scores features built as in training: the
calendar and the scheduled hours come from the message, the rest from the lookup tables of
<model>/portable. A flight of year Y uses the tables made from the three years before Y
(portable/by_year/Y), else the latest earlier set, else the oldest one, so replayed history is not
scored with tables that already know how it ended.

With --same-day the LightGBM model of ml.same_day (<model>/same_day) decides delay_probability, and the
schedule model's figure stays next to it as schedule_probability. It needs the departures of the last
three days, which the job keeps in <output>/recent, one folder per micro-batch. A flight's inputs are as of two
hours before its departure, but it is scored when its message arrives, at departure.

Each micro-batch writes <output>/predictions/batch_id=NNNNNNNN, overwritten if Spark repeats the
batch. With --elasticsearch the rows also go to the index aero-delay-predictions, where scoring a
flight again replaces its document.

What happened to a flight often comes later than the message it is scored on: the replay sends a
`departed` message, then a `landed` one with the arrival delay. A second query keeps
every message that carries an arrival delay and writes <output>/outcomes/batch_id=NNNNNNNN (flight_date,
flight, origin, arrival_delay_minutes), which the dashboard joins to the predictions. With
--elasticsearch the arrival delay is added to the flight's prediction document, as an upsert by the
same key, so it does not matter which of the two arrives first.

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

import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from aviation_stack.flight_schema import load_us_airports, parse_events
from ml import same_day
from ml.delay_prediction import FEATURES, HISTORY_KEYS
from streaming import es_sink, window_stats
from streaming.replay import TOPIC

logger = logging.getLogger(__name__)

INDEX = "aero-delay-predictions"
HOURS = ("dep_hour", "arr_hour")  # integer keys; every other key is text
# The arrival delay of a flight still in the air: later than any moment a prediction asks about
NOT_LANDED = 1e9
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
            F.col("flight_status").alias("status"),
            F.col("aircraft.registration").alias("tail"),
            F.col("departure.delay").alias("departure_delay"),
            (F.col("flight_status") == "cancelled").cast("double").alias("cancelled"),
            F.xxhash64("flight_date", "flight.iata", "departure.iata", "departure.scheduled").alias("id"),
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


def schedule_inputs(rows: DataFrame, lookups: Lookups) -> DataFrame:
    """features() of each flight, with the tables of its year."""
    year = F.year(F.to_date("flight_date"))
    years = [r[0] for r in rows.select(year).distinct().collect()]
    groups = {}
    for y in years:
        groups.setdefault(lookups.choose(y), []).append(y)
    parts = [features(rows.filter(year.isin(ys)), lookups.tables(rows.sparkSession, target))
             for target, ys in sorted(groups.items())]
    return reduce(DataFrame.unionByName, parts)


def score(rows: DataFrame, lookups: Lookups, model: PipelineModel, about, keep=()) -> DataFrame:
    """Predictions for a static frame of flights(), in the columns of the predictions folder."""
    frame = schedule_inputs(rows, lookups)
    p = vector_to_array("probability")[1]
    return model.transform(frame).select(
        *keep,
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


class SameDay:
    """The model of ml.same_day on the stream: remembers the departures seen and adds its probability."""

    def __init__(self, folder):
        import lightgbm as lgb

        with open(os.path.join(folder, "meta.json"), encoding="utf-8") as f:
            self.meta = json.load(f)
        self.booster = lgb.Booster(model_file=os.path.join(folder, "model.txt"))
        self.offsets = pd.read_csv(os.path.join(folder, "offsets.csv"))

    def clocks(self, spark, months):
        """Airport offsets for the (year, month) pairs asked; a later year uses the latest one known."""
        parts = []
        for year, month in months:
            same = self.offsets[self.offsets["Month"] == month]
            earlier = same[same["Year"] <= year]
            chosen = earlier if len(earlier) else same
            chosen = chosen[chosen["Year"] == (chosen["Year"].max() if len(earlier) else chosen["Year"].min())]
            parts.append(chosen.assign(Year=year))
        table = pd.concat(parts)[["Year", "Month", "airport", "offset"]]
        return spark.createDataFrame(table, "Year int, Month int, airport string, offset double")

    def events(self, rows: DataFrame) -> DataFrame:
        """flights() rows as same_day.FLIGHT_COLUMNS."""
        departure, arrival = F.to_timestamp("scheduled"), F.to_timestamp("arrival_scheduled")
        months = [(r[0], r[1]) for r in rows.select(F.year("flight_date"), F.month("flight_date")).distinct().collect()]
        clocks = F.broadcast(self.clocks(rows.sparkSession, months))
        minutes = lambda moment: same_day.day_number(F.to_date(moment)) * 1440 + F.hour(moment) * 60 + F.minute(moment)  # noqa: E731
        origin = clocks.select(F.col("Year").alias("y"), F.col("Month").alias("m"), F.col("airport").alias("origin"),
                               F.col("offset").alias("origin_offset"))
        dest = clocks.select(F.col("Year").alias("y"), F.col("Month").alias("m"), F.col("airport").alias("dest"),
                             F.col("offset").alias("dest_offset"))
        return (
            rows.withColumn("y", F.year("flight_date")).withColumn("m", F.month("flight_date"))
            .join(origin, ["y", "m", "origin"]).join(dest, ["y", "m", "dest"], "left")
            .select(
                "id", (minutes(departure) - F.col("origin_offset")).cast("long").alias("t"),
                (minutes(arrival) - F.col("dest_offset")).cast("long").alias("arrival_t"), "airline", "tail", "origin", "dest",
                F.when(F.col("cancelled") == 0, F.col("departure_delay")).cast("double").alias("dep_delay"),
                F.col("arrival_delay").cast("double").alias("arr_delay"), "cancelled",
                (F.col("status") == "active").alias("in_the_air"))
        )

    def remember_arrivals(self, arrived: DataFrame, output, batch_id):
        """The landed and diverted messages: they come after the departure the flight was scored on."""
        found = arrived.select("id", F.col("arrival_delay").cast("double").alias("arrived_delay"))
        found.coalesce(1).write.mode("overwrite").parquet(
            os.path.join(output, "recent_arrivals", f"batch_id={batch_id:08d}"))

    def with_arrivals(self, known: DataFrame, output) -> DataFrame:
        """events() rows with what has been heard since: the arrival delay, or that the flight is still up."""
        folder = os.path.join(output, "recent_arrivals")
        if os.path.exists(folder):
            heard = known.sparkSession.read.parquet(folder).dropDuplicates(["id"])
            known = known.join(heard.select("id", "arrived_delay", F.lit(True).alias("heard")), "id", "left")
        else:
            known = known.withColumn("arrived_delay", F.lit(None).cast("double")).withColumn("heard", F.lit(None).cast("boolean"))
        return known.withColumn(
            "arr_delay",
            F.when(F.col("heard"), F.col("arrived_delay"))
            .when(F.col("in_the_air"), F.lit(NOT_LANDED))
            .otherwise(F.col("arr_delay")))

    def add(self, rows: DataFrame, scored: DataFrame, lookups: Lookups, output, batch_id) -> DataFrame:
        """scored (with id) with this model's probability in front and the schedule model's kept beside it."""
        spark = rows.sparkSession
        remembered = os.path.join(output, "recent")
        self.events(rows).coalesce(1).write.mode("overwrite").parquet(os.path.join(remembered, f"batch_id={batch_id:08d}"))
        asking = spark.read.parquet(os.path.join(remembered, f"batch_id={batch_id:08d}")).dropDuplicates(["id"])
        first = asking.agg(F.min("t")).first()[0]
        known = spark.read.parquet(remembered).filter(F.col("t") >= first - same_day.REACH).dropDuplicates(["id"])
        known = self.with_arrivals(known, output)
        today = same_day.features(known.select(*same_day.FLIGHT_COLUMNS), asking.select(*same_day.FLIGHT_COLUMNS))
        inputs = (
            schedule_inputs(rows.dropDuplicates(["id"]), lookups).join(today, "id", "left")
            .select("id", *FEATURES, *same_day.SAME_DAY, *same_day.WHO.values()).toPandas()
        )
        if "codes" in self.meta:  # a model trained before the airline and airports were inputs has none
            inputs = same_day.encode(inputs, self.meta["codes"])
        # A micro-batch fits the driver, so LightGBM scores it there and the executors need nothing new
        p = self.booster.predict(inputs[self.meta["inputs"]].astype("float32"))
        found = spark.createDataFrame(pd.DataFrame({"id": inputs["id"], "p": p}), "id long, p double")
        flagged = (F.col("p") >= F.lit(self.meta["threshold"])).cast("int")
        return (
            scored.join(found, "id", "left")
            .withColumn("schedule_probability", F.col("delay_probability"))
            .withColumn("schedule_flagged", F.col("predicted_delayed"))
            # A flight at an airport without a known clock keeps the schedule model's answer
            .withColumn("delay_probability", F.coalesce("p", "schedule_probability"))
            .withColumn("predicted_delayed", F.when(F.col("p").isNull(), F.col("schedule_flagged")).otherwise(flagged))
            .withColumn("model", F.when(F.col("p").isNull(), F.col("model")).otherwise(F.lit(self.meta["model"])))
            .withColumn("model_version",
                        F.when(F.col("p").isNull(), F.col("model_version")).otherwise(F.lit(self.meta["version"])))
            .drop("p")
        )


def load_model(folder):
    """The Spark model, its lookup tables, and what the predictions record about it."""
    with open(os.path.join(folder, "run_info.json"), encoding="utf-8") as f:
        info = json.load(f)
    about = {"best_model": info["best_model"], "threshold": info["threshold"], "version": info.get("version", "unknown")}
    return PipelineModel.load(os.path.join(folder, "model")), Lookups(os.path.join(folder, "portable")), about


def batch_writer(output, model, lookups, about, elasticsearch=None, today=None):
    """foreachBatch sink: one folder per micro-batch, overwritten if the batch is repeated."""

    def write(rows, batch_id):
        if "arrival_only" in rows.columns:  # see with_final_events()
            today.remember_arrivals(rows.filter("arrival_only"), output, batch_id)
            rows = rows.filter(~F.col("arrival_only")).drop("arrival_only")
        rows.persist()
        if not rows.isEmpty():
            if today:
                scored = today.add(rows, score(rows, lookups, model, about, keep=("id",)), lookups, output, batch_id)
                scored = scored.drop("id").persist()
            else:
                scored = score(rows, lookups, model, about).persist()
            scored.coalesce(1).write.mode("overwrite").parquet(
                os.path.join(output, "predictions", f"batch_id={batch_id:08d}"))
            if elasticsearch:
                es_sink.to_elasticsearch(scored, INDEX, elasticsearch)
            scored.unpersist()
        rows.unpersist()

    return write


def start_query(flights_df, output, checkpoint, model, lookups, about, trigger=None, elasticsearch=None, today=None):
    writer = (
        flights_df.writeStream.queryName("delay_predictions").outputMode("append")
        .foreachBatch(batch_writer(output, model, lookups, about, elasticsearch, today))
        .option("checkpointLocation", os.path.join(checkpoint, "delay_predictions"))
    )
    if trigger:
        writer = writer.trigger(**trigger)
    return writer.start()


def with_final_events(scheduled: DataFrame, messages: DataFrame) -> DataFrame:
    """The flights to score, and beside them the landed and diverted messages for the same-day model.

    One query reads both, so a micro-batch knows of every landing sent before its departures.
    """
    final = messages.filter(F.col("status").isin("landed", "diverted"))
    return scheduled.withColumn("arrival_only", F.lit(False)).unionByName(final.withColumn("arrival_only", F.lit(True)))


def arrivals(flights_df: DataFrame) -> DataFrame:
    """The messages of flights() that carry an arrival delay.

    No watermark: event_time is the departure, and the landed message comes hours after it, so a
    watermark on it would drop the arrivals of long flights."""
    return flights_df.filter(F.col("arrival_delay").isNotNull())


def outcomes(rows: DataFrame) -> DataFrame:
    """What happened to each flight: its key in the predictions, and how late it arrived."""
    return rows.select(
        F.to_date("flight_date").alias("flight_date"),
        "flight",
        "origin",
        F.col("arrival_delay").cast("int").alias("arrival_delay_minutes"),
    )


def outcome_writer(output, elasticsearch=None):
    """foreachBatch sink of the arrivals: one folder per micro-batch, overwritten if the batch is repeated."""

    def write(rows, batch_id):
        # A message sent twice writes the same value again; the dashboard and the upsert keep one
        found = outcomes(rows).dropDuplicates(["flight_date", "flight", "origin"]).persist()
        if not found.isEmpty():
            found.coalesce(1).write.mode("overwrite").parquet(
                os.path.join(output, "outcomes", f"batch_id={batch_id:08d}"))
            if elasticsearch:
                # Same id as the prediction: the arrival delay is added to its document
                es_sink.to_elasticsearch(found, INDEX, elasticsearch)
        found.unpersist()

    return write


def start_outcome_query(arrived_df, output, checkpoint, trigger=None, elasticsearch=None):
    writer = (
        arrived_df.writeStream.queryName("flight_outcomes").outputMode("append")
        .foreachBatch(outcome_writer(output, elasticsearch))
        .option("checkpointLocation", os.path.join(checkpoint, "flight_outcomes"))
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
    parser.add_argument("--same-day", action="store_true", help="Also use the model in <model>/same_day (ml.same_day)")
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
    today = SameDay(os.path.join(args.model, "same_day")) if args.same_day else None
    if today:
        logger.info("Model %s, version %s", today.meta["model"], today.meta["version"])

    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
    )
    if args.max_offsets:
        reader = reader.option("maxOffsetsPerTrigger", args.max_offsets)

    messages = flights(parse_events(reader.load()), load_us_airports())
    scheduled = window_stats.deduplicated(messages, args.watermark)
    trigger = {"availableNow": True} if args.available_now else {"processingTime": args.trigger}
    checkpoint = args.checkpoint or os.path.join(args.output, "checkpoint")
    if today:
        scheduled = with_final_events(scheduled, messages)
    queries = [
        start_query(scheduled, args.output, checkpoint, model, lookups, about, trigger, args.elasticsearch, today),
        start_outcome_query(arrivals(messages), args.output, checkpoint, trigger, args.elasticsearch),
    ]
    window_stats.follow(queries, os.path.join(args.output, "score_progress.jsonl"), args.duration)
    for query in queries:
        query.stop()
    spark.stop()


if __name__ == "__main__":
    main()
