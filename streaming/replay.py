"""Replay historical flights into Kafka as AviationStack-shaped messages.

The live API gives only a few hundred flights a day. This sends real BTS flights from the
master dataset instead, in the order their departures happened, so the streaming job can
be shown and measured under load. It uses its own topic: replayed history never mixes
with live data.

On purpose, a share of the messages can arrive late (--late-fraction) or twice
(--duplicate-fraction), to show what the watermark and the deduplication do.

Times are the local clock of the departure airport, as BTS and AviationStack give them.

Usage:
  python -m streaming.replay --master /out/history --start 2024-07-19 --end 2024-07-20 --rate 2000
"""

import argparse
import datetime as dt
import json
import logging
import os
import random
import time
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests

from batch.ingest_history import month_range, parquet_path

logger = logging.getLogger(__name__)

TOPIC = "aviation.replay"
# A flight from nowhere, far in the future: it moves the watermark past the real data,
# so the last windows are closed and written out
MARKER = "ZZZ"
MARKER_HOURS = 48
WEBHDFS_PORT = 9870  # the NameNode's HTTP port
COLUMNS = [
    "FlightDate", "Reporting_Airline", "Flight_Number_Reporting_Airline", "Origin", "Dest",
    "CRSDepTime", "DepDelay", "CRSArrTime", "ArrDelay", "Cancelled", "Diverted", "Tail_Number",
]


def clock(day, hhmm):
    """BTS writes times as HHMM integers; 2400 means midnight at the end of the day."""
    return dt.datetime.combine(day, dt.time()) + dt.timedelta(hours=hhmm // 100, minutes=hhmm % 100)


def stamp(moment):
    return moment.strftime("%Y-%m-%dT%H:%M:%S+00:00") if moment else None


def to_event(row):
    """One BTS row as a message. Returns (event time, message)."""
    day = row["FlightDate"]
    scheduled = clock(day, row["CRSDepTime"])
    delay = row["DepDelay"]
    cancelled = row["Cancelled"] == 1
    departed = not cancelled and delay is not None
    actual = scheduled + dt.timedelta(minutes=delay) if departed else None

    arrival = None
    if row["CRSArrTime"] is not None:
        arrival = clock(day, row["CRSArrTime"])
        if arrival < scheduled:  # lands after midnight
            arrival += dt.timedelta(days=1)

    status = "cancelled" if cancelled else "diverted" if row["Diverted"] == 1 else "landed"
    airline, number = row["Reporting_Airline"], str(row["Flight_Number_Reporting_Airline"])
    message = {
        "flight_date": day.isoformat(),
        "flight_status": status,
        "departure": {
            "iata": row["Origin"],
            "scheduled": stamp(scheduled),
            "actual": stamp(actual),
            "delay": int(delay) if departed else None,
        },
        "arrival": {
            "iata": row["Dest"],
            "scheduled": stamp(arrival),
            "delay": None if row["ArrDelay"] is None else int(row["ArrDelay"]),
        },
        "airline": {"iata": airline},
        "flight": {"number": number, "iata": airline + number, "codeshared": None},
    }
    if row.get("Tail_Number"):
        message["aircraft"] = {"registration": row["Tail_Number"]}
    # The moment the departure, or the cancelled slot, became known
    return actual or scheduled, message


def month_source(path):
    """What pyarrow reads for a month: the file itself, or for hdfs:// its bytes over WebHDFS.

    pyarrow would need the native Hadoop library to open HDFS, which the Spark image lacks.
    """
    if not path.startswith("hdfs://"):
        return path
    url = urlsplit(path)
    address = f"http://{url.hostname}:{WEBHDFS_PORT}/webhdfs/v1{url.path}"
    response = requests.get(address, params={"op": "OPEN"}, timeout=120)  # redirects to a DataNode
    response.raise_for_status()
    return pa.BufferReader(response.content)


def read_events(master, start, end):
    """Events of every flight scheduled from start to end (dates, inclusive), in event time order."""
    events = []
    for year, month in month_range((start.year, start.month), (end.year, end.month)):
        table = pq.read_table(month_source(parquet_path(master, year, month)), columns=COLUMNS)
        day = table["FlightDate"]
        table = table.filter(pc.and_(pc.greater_equal(day, start), pc.less_equal(day, end)))
        events += [to_event(row) for row in table.to_pylist() if row["CRSDepTime"] is not None]
    events.sort(key=lambda e: e[0])
    return events


def delivery_order(events, late_fraction=0.0, late_minutes=90, duplicate_fraction=0.0, seed=42):
    """Return the messages in the order they are sent.

    A late message is delivered as if it happened late_minutes after its event time.
    A duplicate is a second copy delivered a few minutes after the first.
    """
    chance = random.Random(seed)
    queue = []
    for i, (moment, message) in enumerate(events):
        arrives = moment
        if chance.random() < late_fraction:
            arrives += dt.timedelta(minutes=late_minutes)
        queue.append((arrives, i, message))
        if chance.random() < duplicate_fraction:
            queue.append((arrives + dt.timedelta(minutes=chance.randint(1, 10)), i, message))
    queue.sort(key=lambda q: (q[0], q[1]))
    return [message for _, _, message in queue]


def marker(after):
    moment = stamp(after + dt.timedelta(hours=MARKER_HOURS))
    return {
        "flight_date": moment[:10],
        "flight_status": "landed",
        "departure": {"iata": MARKER, "scheduled": moment, "actual": moment, "delay": 0},
        "arrival": {"iata": MARKER, "scheduled": moment, "delay": 0},
        "airline": {"iata": MARKER},
        "flight": {"number": "0", "iata": MARKER + "0", "codeshared": None},
    }


def progress_file(path, flights, messages):
    """A report for send() that keeps a small JSON file up to date, read by the dashboard."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)

    def report(sent):
        with open(path + ".tmp", "w", encoding="utf-8") as f:
            json.dump({"flights": flights, "messages": messages, "sent": sent}, f)
        os.replace(path + ".tmp", path)  # a reader never sees half a file

    report(0)
    return report


def send(producer, topic, messages, rate=0, report=None):
    """Send the messages, at most `rate` per second (0: as fast as possible).

    Raises if Kafka did not accept one of them, so a run never ends quietly with a gap.
    """
    started = time.monotonic()
    refused = []
    for sent, message in enumerate(messages, 1):
        producer.send(topic, key=message["departure"]["iata"], value=message).add_errback(refused.append)
        if rate:
            ahead = sent / rate - (time.monotonic() - started)
            if ahead > 0.05:
                time.sleep(ahead)
        if report and sent % 5000 == 0:
            report(sent)
        if sent % 20000 == 0:
            logger.info("%d messages sent", sent)
    producer.flush()
    if refused:
        raise RuntimeError(f"Kafka did not accept {len(refused)} messages, the first: {refused[0]}")
    if report:
        report(len(messages))
    return time.monotonic() - started


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description="Replay historical flights into Kafka")
    parser.add_argument("--master", required=True, help="Folder built by batch.ingest_history")
    parser.add_argument("--start", required=True, type=dt.date.fromisoformat, help="YYYY-MM-DD")
    parser.add_argument("--end", type=dt.date.fromisoformat, help="YYYY-MM-DD, default: --start")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument("--rate", type=int, default=0, help="Messages per second, 0 for no limit")
    parser.add_argument("--late-fraction", type=float, default=0.0)
    parser.add_argument("--late-minutes", type=int, default=90)
    parser.add_argument("--duplicate-fraction", type=float, default=0.0)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--no-marker", action="store_true", help="Leave the last windows open")
    parser.add_argument("--progress", help="JSON file to keep up to date with the messages sent")
    args = parser.parse_args()

    from kafka import KafkaProducer  # kafka-python

    events = read_events(args.master, args.start, args.end or args.start)
    if not events:
        raise SystemExit("No flights in that date range")
    messages = delivery_order(
        events, args.late_fraction, args.late_minutes, args.duplicate_fraction, args.seed
    )
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap.split(","),
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=20,
        # Wait for every in-sync copy, and let a retry after a broker failure not add a second one
        acks="all",
        enable_idempotence=True,
    )
    logger.info("Replaying %d flights as %d messages to %s", len(events), len(messages), args.topic)
    report = progress_file(args.progress, len(events), len(messages)) if args.progress else None
    seconds = send(producer, args.topic, messages, args.rate, report)
    if not args.no_marker:
        send(producer, args.topic, [marker(events[-1][0])])
    logger.info("Sent %d messages in %.1f s (%.0f per second)", len(messages), seconds, len(messages) / seconds)


if __name__ == "__main__":
    main()
