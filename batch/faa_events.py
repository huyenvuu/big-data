"""FAA events: the airport restrictions the FAA reported, as a table and a daily batch view.

The FAA NAS Status API serves only what is in force now, never the past. aviation_stack/faa_poller.py
sends it to Kafka (aviation.faa) every 300 s and batch/archiver.py keeps the messages in HDFS, so the
history the FAA does not keep is built here, from the archive, and recomputed whole on every run.

Input (the archive of aviation.faa, one JSON message per row in `value`):
  * faa_status: an item when it first appears (ground delay program, ground stop, airport closure,
    arrival/departure delays), with its airport, category and fields (Reason, Avg, Max, Start, ...);
  * snapshot: the ids of every item in force at one FAA Update_Time.

Output, two batch views next to the others (default hdfs:///views):
  faa_events         one row per item: airport, kind, reason, delays in minutes, first_seen,
                     last_seen (last snapshot that listed it), ended_at (first snapshot that no longer
                     did; empty while in force), hours, active
  faa_airport_daily  one row per airport and UTC day, for days already closed: the hours each kind of
                     restriction was in force, the number of items and the largest delays. Keyed by
                     (airport, flight_date) like the airport windows, so the serving layer can put
                     restrictions next to delay and cancellation rates

Times are what the poller saw: first_seen is when an item first appeared to it, not the FAA's own
start (Start/Reopen are kept as text: they carry no year), and the real end lies between last_seen
and ended_at (one poll apart, about 5 minutes). A day is closed once a snapshot of a later day exists;
the current day belongs to the speed layer.

Closures "CLSD TO ..." close an airport only to some aircraft (general aviation, transients, VTOL)
and last months; they are kept apart (closure_partial), or they would hide the closures that stop
airline flights.

Usage (on the cluster, after `TOPIC=aviation.faa bash k8s/archiver.sh`):
  python -m batch.faa_events --raw hdfs://.../raw/aviation/aviation.faa --output hdfs://.../views
"""

import argparse
import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from batch import fs

logger = logging.getLogger(__name__)

SOURCE = "faa_nas_status"
ITEM, SNAPSHOT = "faa_status", "snapshot"
# kind -> column prefix of faa_airport_daily; every kind gets its columns, even with no item yet
KINDS = ("ground_delay", "ground_stop", "closure", "closure_partial", "delay", "other")


def messages(archive):
    """The FAA messages of the archive, parsed."""
    value = F.col("value")
    return (
        archive.select(
            F.get_json_object(value, "$.source").alias("source"),
            F.get_json_object(value, "$.event_type").alias("event_type"),
            F.get_json_object(value, "$.event_id").alias("event_id"),
            F.get_json_object(value, "$.update_time").cast("timestamp").alias("update_time"),
            F.get_json_object(value, "$.category").alias("category"),
            F.get_json_object(value, "$.airport").alias("airport"),
            F.from_json(F.get_json_object(value, "$.fields"),
                        T.MapType(T.StringType(), T.StringType())).alias("fields"),
            F.from_json(F.get_json_object(value, "$.ids"), T.ArrayType(T.StringType())).alias("ids"),
        )
        .filter(F.col("source") == SOURCE)
    )


def minutes(text):
    """'45 minutes', '1 hour and 44 minutes', '2 hours' -> minutes; empty when the text has neither."""
    text = F.col(text) if isinstance(text, str) else text
    hours = F.regexp_extract(text, r"(\d+)\s*hour", 1)
    mins = F.regexp_extract(text, r"(\d+)\s*min", 1)
    found = (hours != "") | (mins != "")
    total = F.coalesce(hours.cast("int"), F.lit(0)) * 60 + F.coalesce(mins.cast("int"), F.lit(0))
    return F.when(text.isNotNull() & found, total)


def kind(category, reason):
    """What the item means for flights, from the FAA's category name and, for closures, the NOTAM."""
    name = F.lower(category)
    return (
        F.when(name.contains("ground delay"), "ground_delay")
        .when(name.contains("ground stop"), "ground_stop")
        .when(name.contains("closure") & F.upper(F.coalesce(reason, F.lit(""))).contains("CLSD TO "),
              "closure_partial")
        .when(name.contains("closure"), "closure")
        .when(name.contains("delay"), "delay")
        .otherwise("other")
    )


def latest_snapshot(msgs):
    """The Update_Time of the newest snapshot: 'now' for the archive."""
    return msgs.filter(F.col("event_type") == SNAPSHOT).agg(F.max("update_time")).first()[0]


def events(msgs, latest):
    """One row per item, with how long it was in force."""
    items = (
        msgs.filter(F.col("event_type") == ITEM)
        # the poller sends an item once; a copy Kafka or a restarted poller sent again is the same row
        .dropDuplicates(["event_id"])
        .select(
            "event_id", "airport", "category",
            F.col("update_time").alias("published"),
            F.col("fields")["Reason"].alias("reason"),
            minutes(F.col("fields")["Avg"]).alias("avg_delay_minutes"),
            minutes(F.coalesce(F.col("fields")["Max"], F.col("fields")["Arrival_Departure.Max"])).alias(
                "max_delay_minutes"),
            F.col("fields")["Start"].alias("start_text"),
            F.coalesce(F.col("fields")["Reopen"], F.col("fields")["End_Time"]).alias("end_text"),
        )
        .withColumn("kind", kind(F.col("category"), F.col("reason")))
    )
    snapshots = msgs.filter(F.col("event_type") == SNAPSHOT).dropDuplicates(["update_time"])
    in_force = (
        snapshots.select("update_time", F.explode("ids").alias("event_id"))
        .groupBy("event_id")
        .agg(F.min("update_time").alias("first_listed"), F.max("update_time").alias("last_listed"))
    )
    rows = (
        items.join(in_force, "event_id", "left")
        .withColumn("first_seen", F.least("published", F.coalesce("first_listed", "published")))
        .withColumn("last_seen", F.greatest("published", F.coalesce("last_listed", "published")))
    )
    # Ended: the first snapshot after the last one that listed the item (snapshots are few: a cross join)
    times = snapshots.select(F.col("update_time").alias("t"))
    ended = (
        rows.select("event_id", "last_seen")
        .join(times, F.col("t") > F.col("last_seen"))
        .groupBy("event_id")
        .agg(F.min("t").alias("ended_at"))
    )
    until = F.coalesce(F.col("ended_at"), F.lit(latest).cast("timestamp"))
    return (
        rows.join(ended, "event_id", "left")
        .withColumn("active", F.col("ended_at").isNull())
        .withColumn("hours", (F.unix_timestamp(until) - F.unix_timestamp("first_seen")) / 3600.0)
        .select("event_id", "airport", "category", "kind", "reason", "avg_delay_minutes", "max_delay_minutes",
                "start_text", "end_text", "first_seen", "last_seen", "ended_at", "hours", "active")
    )


def airport_daily(event_rows, latest):
    """Per airport and closed UTC day: hours in force of each kind, items, largest delays."""
    now = F.lit(latest).cast("timestamp")
    start, end = F.col("first_seen"), F.coalesce(F.col("ended_at"), now)
    days = (
        event_rows.filter(F.col("airport").isNotNull())
        .withColumn("flight_date", F.explode(F.sequence(F.to_date(start), F.to_date(end))))
        .withColumn("day_start", F.col("flight_date").cast("timestamp"))
        .withColumn("day_end", F.date_add("flight_date", 1).cast("timestamp"))
        .withColumn("in_force_hours", (F.unix_timestamp(F.least(end, F.col("day_end")))
                                       - F.unix_timestamp(F.greatest(start, F.col("day_start")))) / 3600.0)
        # A day is closed once a later day has a snapshot: the current one is the speed layer's
        .filter((F.col("in_force_hours") > 0) & (F.col("flight_date") < F.to_date(now)))
    )
    hours = days.groupBy("airport", "flight_date").pivot("kind", list(KINDS)).agg(
        F.round(F.sum("in_force_hours"), 3))
    for k in KINDS:
        hours = hours.withColumnRenamed(k, f"{k}_hours")
    totals = days.groupBy("airport", "flight_date").agg(
        F.countDistinct("event_id").alias("items"),
        F.max("avg_delay_minutes").alias("max_avg_delay_minutes"),
        F.max("max_delay_minutes").alias("max_delay_minutes"),
    )
    return (
        hours.join(totals, ["airport", "flight_date"])
        .fillna(0.0, subset=[f"{k}_hours" for k in KINDS])
        .orderBy("flight_date", "airport")
    )


def write(spark, frame, output, name):
    """Replace one view as a whole, so a reader never sees half of it."""
    final = fs.join(output, name)
    staging = final + ".tmp"
    frame.coalesce(1).write.mode("overwrite").parquet(staging)
    fs.replace_dir(spark, staging, final)
    logger.info("%s: %d rows", name, spark.read.parquet(final).count())


def build(spark, raw, output):
    """Recompute both views from the whole archive. Returns their row counts."""
    if not fs.exists(spark, raw):
        logger.warning("Nothing archived in %s yet", raw)
        return {}
    msgs = messages(spark.read.parquet(raw)).cache()
    latest = latest_snapshot(msgs)
    if latest is None:
        logger.warning("No snapshot in %s yet: nothing tells which items are in force", raw)
        return {}
    event_rows = events(msgs, latest).cache()
    fs.makedirs(spark, output)
    write(spark, event_rows, output, "faa_events")
    write(spark, airport_daily(event_rows, latest), output, "faa_airport_daily")
    counts = {name: spark.read.parquet(fs.join(output, name)).count() for name in ("faa_events", "faa_airport_daily")}
    msgs.unpersist()
    event_rows.unpersist()
    return counts


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="FAA restrictions from the archive, as batch views")
    parser.add_argument("--raw", default=fs.HDFS + "/raw/aviation/aviation.faa",
                        help="Folder of batch.archiver for the topic aviation.faa")
    parser.add_argument("--output", default=fs.HDFS + "/views", help="Where faa_events and faa_airport_daily go")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("aero-faa-events")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(build(spark, args.raw, args.output))
    spark.stop()


if __name__ == "__main__":
    main()
