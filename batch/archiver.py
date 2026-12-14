"""Archiver: copy every Kafka message, unchanged, into HDFS for the batch layer.

In a lambda architecture new data goes to both layers. The speed layer reads Kafka for
fresh results; this job keeps the same messages for ever as raw, append-only data, so the
batch layer can recompute everything from them later.

  * Input: a Kafka topic (live AviationStack flights or the replayed history).
  * Output: Parquet in <output>/<topic>/dt=YYYY-MM-DD, one row per message: the raw JSON and
    where it came from (topic, partition, offset, Kafka time). Nothing is parsed or dropped,
    so a bug in parsing can never lose data.
  * Exactly once: Spark's file sink records each micro-batch in <output>/<topic>/_spark_metadata
    and the Kafka offsets in the checkpoint; a restarted job continues where it stopped and
    readers never see a batch twice.

Run it on a schedule with --available-now (read what is in the topic, then stop; this is what
the Airflow DAG aero_batch_hdfs does) or continuously without it. batch/compact_raw.py then merges the many
small files of each day into one.

Usage (on the cluster, see k8s/archiver.sh):
  python -m batch.archiver --bootstrap kafka-0.kafka.aero.svc.cluster.local:9092 \
      --topic aviation.replay --output hdfs://.../raw/aviation \
      --checkpoint hdfs://.../checkpoints/archiver --available-now
"""

import argparse
import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from batch import fs

logger = logging.getLogger(__name__)

# NOTE [THỐNG NHẤT TÊN - với Trung]: tên topic Kafka. "aviation.flights" = dữ liệu thật từ
# kafka_producer.py, "aviation.replay" = lịch sử phát lại (streaming/replay.py). Nếu Trung đổi
# tên topic thì đổi ở đây (hoặc truyền --topic).
DEFAULT_TOPIC = "aviation.flights"


def raw_records(kafka_df):
    """One row per Kafka message, the value kept as text exactly as it was sent."""
    return kafka_df.select(
        F.col("value").cast("string").alias("value"),
        "topic",
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_time"),
        F.current_timestamp().alias("archived_at"),
        # The day the message reached Kafka: a message is never moved to another day later
        F.to_date("timestamp").cast("string").alias("dt"),
    )


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Archive a Kafka topic into HDFS")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--output", default=fs.HDFS + "/raw/aviation", help="One folder per topic is made inside")
    parser.add_argument("--checkpoint", default=fs.HDFS + "/checkpoints/archiver", help="One folder per topic inside")
    parser.add_argument("--available-now", action="store_true", help="Archive what is in the topic, then stop")
    parser.add_argument("--trigger", default="1 minute", help="Micro-batch interval when running continuously")
    parser.add_argument("--max-offsets", type=int, default=200000, help="Most messages per micro-batch")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName(f"aero-archiver-{args.topic}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        # The first run takes everything the topic still holds; later runs go on from the checkpoint
        .option("startingOffsets", "earliest")
        # Messages Kafka deleted (retention) before they were archived are reported, not fatal
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", args.max_offsets)
        .load()
    )

    target = fs.join(args.output, args.topic)
    writer = (
        raw_records(kafka).writeStream.format("parquet")
        .option("path", target)
        .option("checkpointLocation", fs.join(args.checkpoint, args.topic))
        .partitionBy("dt")
        .outputMode("append")
        .queryName(f"archive-{args.topic}")
    )
    writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime=args.trigger)
    query = writer.start()
    query.awaitTermination()

    progress = query.recentProgress
    archived = sum(p["numInputRows"] for p in progress)
    logger.info("Archived %d messages of %s into %s in %d micro-batches", archived, args.topic, target, len(progress))
    spark.stop()


if __name__ == "__main__":
    main()
