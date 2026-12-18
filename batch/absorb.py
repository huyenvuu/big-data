"""Absorb: Chuyển các chuyến bay đã kết thúc luồng dữ liệu vào tập dữ liệu Master của Batch Layer (/history).

Trong kiến trúc Lambda, Batch Layer tính toán lại các View từ toàn bộ dữ liệu, bao gồm cả dữ liệu mới.

Các chuyến bay mới chỉ được đưa vào Batch Layer thông qua Kafka: batch/archiver.py
lưu tất cả message vào /raw/aviation/<topic>. Job này chuyển dữ liệu của những ngày đã đóng từ Raw
thành dữ liệu theo từng tháng trong /history, với cùng cấu trúc và các cột như dữ liệu do batch/ingest_history.py ghi ra.
Nhờ đó, Spark Batch Views (serving/local_serving.py) và MapReduce có thể đọc chúng như dữ liệu tháng thông thường.

Những message được chuyển thành rows:
- Chỉ các sự kiện cuối cùng (landed, diverted, cancelled),
mỗi sự kiện chứa toàn bộ dòng BTS trong trường bts (streaming/replay_events.py). departed và
day_closed không chứa dữ liệu chuyến bay.
- Mỗi event_id chỉ lấy một dòng: message Kafka gửi trùng, Replay gửi trùng có chủ đích, hay Replay
gửi lại sau `k8s/demo.sh reset` (topic bị tạo lại nên offset bắt đầu lại từ 0, không dùng để phân biệt được).
- Chỉ lấy các chuyến bay có ngày bay sau --master-end (các chuyến bay trước đó đã có trong /history từ BTS)
và không vượt quá ranh giới D.
Ranh giới D: là ngày cuối cùng đã đóng trên tất cả partition trong archive
(Replay gửi day_closed trên mỗi partition sau khi toàn bộ message của ngày đó đã được ghi vào).

Mỗi tháng được dựng lại nguyên tháng từ archive, cho đến khi manifest ghi complete: true (D đã qua
ngày cuối tháng). Sau đó tháng được giữ nguyên, nên mỗi chu kỳ chỉ ghi các tháng còn dở.
--rebuild dựng lại cả các tháng đã đủ, ví dụ sau khi replay một bộ dữ liệu khác vào topic mới.
"""

import argparse
import calendar
import datetime as dt
import json
import logging
import os
import tempfile

import pyarrow as pa
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from batch import fs
from batch.ingest_history import SCHEMA

logger = logging.getLogger(__name__)

FINAL_EVENTS = ("landed", "diverted", "cancelled")
DAY_CLOSED = "day_closed"
# Last day of the BTS master dataset, as MASTER_END in airflow/dags/aero_jobs.py
MASTER_END = "2026-06-30"
STREAM_SOURCE = "stream"

_SPARK_TYPES = {
    pa.int32(): T.IntegerType(),
    pa.float64(): T.DoubleType(),
    pa.string(): T.StringType(),
    pa.date32(): T.DateType(),
}


def history_schema():
    """The columns of /history as Spark types, so the new files match the BTS ones exactly."""
    return T.StructType([T.StructField(f.name, _SPARK_TYPES[f.type]) for f in SCHEMA])


def bts_struct():
    """How `bts` looks in the JSON message: the same fields, the date as an ISO string."""
    return T.StructType([
        T.StructField(f.name, T.StringType() if f.name == "FlightDate" else _SPARK_TYPES[f.type])
        for f in SCHEMA
    ])


def final_rows(archive):
    """One /history row per flight whose final event is in the archive."""
    value = F.col("value")
    events = (
        archive.select(
            F.get_json_object(value, "$.event_type").alias("event_type"),
            F.get_json_object(value, "$.event_id").alias("event_id"),
            F.from_json(F.get_json_object(value, "$.bts"), bts_struct()).alias("bts"),
        )
        .filter(F.col("event_type").isin(*FINAL_EVENTS) & F.col("bts").isNotNull() & F.col("event_id").isNotNull())
        # event_id = flight|scheduled time|event: one per flight, the same in every copy of a message
        .dropDuplicates(["event_id"])
    )
    columns = []
    for field in history_schema():
        source = F.to_date(F.col("bts.FlightDate")) if field.name == "FlightDate" else F.col(f"bts.{field.name}")
        columns.append(source.cast(field.dataType).alias(field.name))
    return events.select(*columns)


def closed_through(archive):
    """The last day closed on every partition the archive has seen; None while one has closed none.

    A partition is (topic, partition), so a folder holding more than one topic is read correctly."""
    partitions = {(r["topic"], r["partition"]) for r in archive.select("topic", "partition").distinct().collect()}
    closes = (
        archive.filter(F.get_json_object("value", "$.event_type") == DAY_CLOSED)
        .groupBy("topic", "partition")
        .agg(F.max(F.get_json_object("value", "$.day")).alias("day"))
        .collect()
    )
    last = {(r["topic"], r["partition"]): r["day"] for r in closes}
    if not partitions or any(last.get(p) is None for p in partitions):
        return None
    return dt.date.fromisoformat(min(last[p] for p in partitions))


def month_name(year, month):
    return f"{year}_{month:02d}"


def read_manifest(spark, history, name):
    path = fs.join(history, "manifest", f"{name}.json")
    if not fs.exists(spark, path):
        return None
    if not fs.is_remote(path):
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    return json.loads("\n".join(r["value"] for r in spark.read.text(path).collect()))


def write_text(spark, path, text):
    if not fs.is_remote(path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path + ".tmp", "w", encoding="utf-8") as f:
            f.write(text)
        os.replace(path + ".tmp", path)
        return
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as f:
        f.write(text)
    try:
        fs.upload(spark, f.name, path)
    finally:
        os.remove(f.name)


def write_month(spark, rows, history, name):
    """Write the rows as the single file flights/<name>.parquet, as ingest_history does."""
    staging = fs.join(history, "_absorb", name)
    rows.coalesce(1).write.mode("overwrite").option("compression", "zstd").parquet(staging)
    parts = [n for n in fs.list_names(spark, staging) if n.startswith("part-") and n.endswith(".parquet")]
    if len(parts) != 1:
        raise IOError(f"Expected one Parquet file in {staging}, found {parts}")
    # A rename does not make the folder it moves into (os.replace raises, HDFS returns false): a new
    # history, with no BTS month yet, has no flights/ folder
    fs.makedirs(spark, fs.join(history, "flights"))
    # replace_dir works for a file too: delete the old month, then rename the new file into place
    fs.replace_dir(spark, fs.join(staging, parts[0]), fs.join(history, "flights", f"{name}.parquet"))
    fs.delete(spark, staging)


def absorb(spark, raw, history, boundary=None, master_end=dt.date.fromisoformat(MASTER_END), dry_run=False,
           rebuild=False):
    """Absorb the closed days into history. Returns {month name: rows written}."""
    if not fs.exists(spark, raw):
        logger.warning("Nothing archived in %s yet", raw)
        return {}
    archive = spark.read.parquet(raw).select("value", "topic", "partition", "offset").cache()

    closed = closed_through(archive)
    if boundary is None:
        boundary = closed
    elif closed is None or closed < boundary:
        raise SystemExit(f"The archive has closed days only through {closed}, not {boundary}: "
                         "run batch/archiver.py first")
    if boundary is None or (master_end is not None and boundary <= master_end):
        logger.info("No closed day after the master's last day %s (boundary %s): nothing to absorb",
                    master_end, boundary)
        return {}

    topics = sorted(r["topic"] for r in archive.select("topic").distinct().collect())
    wanted = F.col("FlightDate") <= F.lit(boundary)
    if master_end is not None:  # None: no BTS master to protect (Airflow's master_end "", synthetic data)
        wanted &= F.col("FlightDate") > F.lit(master_end)
    rows = final_rows(archive).filter(wanted).cache()
    months = sorted((r["Year"], r["Month"]) for r in rows.select("Year", "Month").distinct().collect())
    logger.info("Boundary %s: %d month(s) to absorb from %s", boundary, len(months), raw)

    written = {}
    for year, month in months:
        name = month_name(year, month)
        manifest = read_manifest(spark, history, name)
        if manifest and manifest.get("source") != STREAM_SOURCE:
            logger.warning("%s is in history from %s already: left alone", name, manifest.get("source"))
            continue
        if manifest and manifest.get("complete") and not rebuild:
            logger.info("%s was absorbed whole (through %s): left alone", name, manifest.get("through"))
            continue
        month_rows = rows.filter((F.col("Year") == year) & (F.col("Month") == month)).orderBy(
            "FlightDate", "Reporting_Airline", "Flight_Number_Reporting_Airline", "Origin")
        count = month_rows.count()
        written[name] = count
        if dry_run:
            logger.info("[dry run] %s: %d flights", name, count)
            continue
        write_month(spark, month_rows, history, name)
        last_day = dt.date(year, month, calendar.monthrange(year, month)[1])
        entry = {
            "year": year,
            "month": month,
            "rows": count,
            "source": STREAM_SOURCE,
            "topics": topics,
            "through": min(boundary, last_day).isoformat(),
            "complete": boundary >= last_day,
            "absorbed_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        }
        # The manifest goes last: a month without it is written again on the next run
        write_text(spark, fs.join(history, "manifest", f"{name}.json"), json.dumps(entry))
        logger.info("%s: %d flights through %s", name, count, entry["through"])
    archive.unpersist()
    rows.unpersist()
    return written


def date_or_none(text):
    """YYYY-MM-DD, or "" / "None" (an XCom or Param of None rendered by Jinja) for none."""
    return None if text in ("", "None") else dt.date.fromisoformat(text)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Absorb the stream's closed days into the master dataset")
    parser.add_argument("--raw", default=fs.HDFS + "/raw/aviation/aviation.replay",
                        help="Folder of batch.archiver for one topic (or of batch.compact_raw)")
    parser.add_argument("--history", default=fs.HDFS + "/history", help="Master dataset: flights/ and manifest/")
    parser.add_argument("--boundary", type=date_or_none, default=None,
                        help="Absorb through this day (default: the last day the archive closed)")
    parser.add_argument("--master-end", type=date_or_none, default=dt.date.fromisoformat(MASTER_END),
                        help='Last day of the BTS master dataset; earlier days are never absorbed ("" for none)')
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--rebuild", action="store_true",
                        help="Write again the months absorbed whole (complete: true) too")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("aero-absorb")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    written = absorb(spark, args.raw, args.history, args.boundary, args.master_end, args.dry_run, args.rebuild)
    print(json.dumps(written))
    spark.stop()


if __name__ == "__main__":
    main()
