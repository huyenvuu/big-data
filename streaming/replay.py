"""Replay historical flights into Kafka as AviationStack-shaped messages.

The live API gives only a few hundred flights a day. This sends real BTS flights from the
master dataset instead, so the streaming job can be shown and measured under load. It uses its
own topic: replayed history never mixes with live data.

Each flight is a short lifecycle (streaming.replay_events): `departed` at its departure, then
one final event (landed, diverted or cancelled) carrying the BTS row. Once every message of a day
is sent, a `day_closed` marker goes to every partition; a new run reads those markers back and
starts after the last day every partition has closed. A run that finished (end marker ZZZ sent)
cannot be extended: the marker moved the stream's watermark 48 h ahead, so reset first
(bash k8s/demo.sh reset).

On purpose, a share of the messages can arrive late (--late-fraction) or twice
(--duplicate-fraction), to show what the watermark and the deduplication do.

Times are the local clock of the departure airport, as BTS and AviationStack give them.
--speed runs event time that many times faster than the wall clock (1440: a day per minute);
--fast-until sends the days up to a date as fast as possible first.

Usage:
  python -m streaming.replay --master /out/history --start 2024-07-19 --end 2024-07-20 --speed 1440
"""

import argparse
import datetime as dt
import json
import logging
import os
import signal
import time
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests

from batch.ingest_history import parquet_path
from streaming import replay_schedule
from streaming.replay_events import CANCELLED, DAY_CLOSED, DEPARTED, clock, lifecycle, stamp
from streaming.replay_schedule import Delivery

logger = logging.getLogger(__name__)

TOPIC = "aviation.replay"
# A flight from nowhere, far in the future: it moves the watermark past the real data,
# so the last windows are closed and written out
MARKER = "ZZZ"
MARKER_HOURS = 48
WEBHDFS_PORT = 9870  # the NameNode's HTTP port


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


def one_per_flight(events):
    """The message the stream keeps for each flight: its first event, departed or cancelled.

    The streaming job deduplicates on the flight, so the later final event never counts; the
    batch check needs only these (and stays small: the final events carry the whole BTS row).
    """
    return [m for _, m in events if m["event_type"] in (DEPARTED, CANCELLED)]


def first_events(master, start, end):
    """one_per_flight over start..end, one day at a time: the final events, with their whole
    BTS row, never pile up (verify runs this in a Spark driver with little memory)."""
    return [m for day in days_between(start, end) for m in one_per_flight((e.at, e.message) for e in day_events(master, day))]


def month_table(master, year, month, _cache={}):
    """One month of the master dataset; the last month read stays in memory."""
    if (master, year, month) not in _cache:
        _cache.clear()
        _cache[(master, year, month)] = pq.read_table(month_source(parquet_path(master, year, month)))
    return _cache[(master, year, month)]


def read_day(master, day):
    """The lifecycle events of the flights scheduled on `day`, and how many final events were clamped."""
    table = month_table(master, day.year, day.month)
    table = table.filter(pc.equal(table["FlightDate"], pa.scalar(day, pa.date32())))
    events, clamped = [], 0
    for row in table.to_pylist():
        if row["CRSDepTime"] is None:
            continue
        flight, moved = lifecycle(row)
        events += flight
        clamped += moved
    return events, clamped


def day_events(master, day):
    return read_day(master, day)[0]


def days_between(start, end):
    return [start + dt.timedelta(days=i) for i in range((end - start).days + 1)]


def read_events(master, start, end):
    """Lifecycle events of every flight scheduled from start to end (dates, inclusive), in event time order."""
    events = [(e.at, e.message) for day in days_between(start, end) for e in day_events(master, day)]
    events.sort(key=lambda e: e[0])
    return events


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


def progress_file(path, flights, messages, run=None):
    """A report for send() that keeps a small JSON file up to date, read by the dashboard.

    run: the settings of this run, kept beside the progress so a result can be traced and
    repeated. report(sent, **extra) also stores extra fields, e.g. the topic's end offsets.
    """
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    state = {"flights": flights, "messages": messages, "sent": 0}
    if run is not None:
        state["run"] = run

    def report(sent, **extra):
        state["sent"] = sent
        state.update(extra)
        with open(path + ".tmp", "w", encoding="utf-8") as f:
            json.dump(state, f, default=str)
        os.replace(path + ".tmp", path)  # a reader never sees half a file

    report(0)
    return report


def end_offsets(consumer, topic):
    """{partition: offset of the next message}: what the topic holds once the run is flushed."""
    from kafka import TopicPartition

    tps = [TopicPartition(topic, p) for p in sorted(consumer.partitions_for_topic(topic) or ())]
    return {tp.partition: offset for tp, offset in consumer.end_offsets(tps).items()}


def send(producer, topic, records, pacer=None, report=None):
    """Send (delivery, None, None) and (None, day_closed message, partition) records.

    A flight message goes by its key; a day_closed marker to its own partition. The pacer says
    how long to wait before each flight message. Raises if Kafka did not accept one of them, so a
    run never ends quietly with a gap; before a day's closes, the producer is flushed and a refusal
    raises there, so no day is closed over a hole. Returns the seconds spent.
    """
    started = time.monotonic()
    refused = []
    sent = 0
    checked = None  # the last day whose messages were confirmed before its closes went out

    def check():
        if refused:
            raise RuntimeError(f"Kafka did not accept {len(refused)} messages, the first: {refused[0]}")

    try:
        for delivery, close, partition in records:
            if delivery is None:
                if close["day"] != checked:  # a close promises every message of its day is stored
                    producer.flush()
                    check()
                    checked = close["day"]
                producer.send(topic, key=DAY_CLOSED, value=close, partition=partition).add_errback(refused.append)
                continue
            sent += 1
            if pacer:
                ahead = pacer.delay(delivery.at, sent, time.monotonic())
                if ahead > 0.05:
                    time.sleep(ahead)
            producer.send(topic, key=delivery.key, value=delivery.message, partition=None).add_errback(refused.append)
            if report and sent % 5000 == 0:
                report(sent)
            if sent % 20000 == 0:
                logger.info("%d messages sent", sent)
    finally:
        # also when stopped: each partition then holds every message handed over, with no
        # hole a resumed run would fill behind the stream's watermark
        producer.flush()
    check()
    if report:
        report(sent)
    return time.monotonic() - started


def last_closed_days(consumer, topic, chunk=20000):
    """Read the topic back from its end, `chunk` offsets at a time, until a day_closed marker.

    Returns (the last day each partition has closed, or None when it has none left; whether a
    partition ends with the ZZZ end marker after its last close, i.e. a run finished there).
    """
    from kafka import TopicPartition  # kafka-python

    result, ended = {}, False
    for p in sorted(consumer.partitions_for_topic(topic) or ()):
        tp = TopicPartition(topic, p)
        consumer.assign([tp])
        first, high = consumer.beginning_offsets([tp])[tp], consumer.end_offsets([tp])[tp]
        result[p], closed_at, marker_at = None, -1, -1
        while high > first and result[p] is None:
            low = max(first, high - chunk)
            consumer.seek(tp, low)
            idle = 0
            while consumer.position(tp) < high and idle < 10:
                batch = consumer.poll(timeout_ms=1000).get(tp, [])
                idle = 0 if batch else idle + 1
                for record in batch:
                    if record.offset >= high:
                        continue
                    if record.key == DAY_CLOSED.encode():
                        day = dt.date.fromisoformat(json.loads(record.value)["day"])
                        result[p] = max(day, result[p] or day)
                        closed_at = max(closed_at, record.offset)
                    elif record.key == MARKER.encode():
                        marker_at = max(marker_at, record.offset)
            high = low
        ended = ended or marker_at > closed_at
    return result, ended


def exit_on_sigterm():
    """Let `kill` (SIGTERM) unwind through send(), which flushes the producer before exiting."""
    def stop(signum, frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, stop)


def key_partitioner(producer, partitions):
    """The partition `producer` gives a key: its own key_serializer and partitioner, as KafkaProducer
    calls them (all partitions sorted; a keyed message does not depend on which ones are available)."""
    serialize, choose = producer.config["key_serializer"], producer.config["partitioner"]
    return lambda key: choose(serialize(key), sorted(partitions), list(partitions))


def optional_date(text):
    """argparse type: YYYY-MM-DD, or "" for none (Airflow passes unset form fields as "")."""
    return dt.date.fromisoformat(text) if text else None


def check_range(start, end):
    if start > end:
        raise SystemExit(f"--start {start} is after --end {end}")


def closing_marker(resume, end, ended):
    """When the end marker is still owed: days were closed (resume) but no marker followed them.
    Returns the moment the marker counts from, past the last closed day, or None."""
    if resume is None or ended:
        return None
    return dt.datetime.combine(max(end, resume) + dt.timedelta(days=1), dt.time(12))


def effective_start(requested, resume):
    """The first day to send: the day after the resume point when the topic already has one."""
    if resume is None:
        return requested
    logger.warning("resuming after %s (requested start %s)", resume, requested)
    return resume + dt.timedelta(days=1)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description="Replay historical flights into Kafka")
    parser.add_argument("--master", required=True, help="Folder built by batch.ingest_history")
    parser.add_argument("--start", required=True, type=dt.date.fromisoformat, help="YYYY-MM-DD")
    parser.add_argument("--end", type=optional_date, help="YYYY-MM-DD, default: --start")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument("--speed", type=float, help="Event time per wall-clock time, e.g. 1440 for a day per minute")
    parser.add_argument("--fast-until", type=optional_date, help="YYYY-MM-DD: send days up to it unpaced")
    parser.add_argument("--rate", type=int, default=0, help="Messages per second when --speed is not given, 0 for no limit")
    parser.add_argument("--late-fraction", type=float, default=0.0)
    parser.add_argument("--late-minutes", type=int, default=90)
    parser.add_argument("--duplicate-fraction", type=float, default=0.0)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--no-marker", action="store_true", help="Leave the last windows open")
    parser.add_argument("--progress", help="JSON file to keep up to date with the messages sent")
    args = parser.parse_args()

    from kafka import KafkaConsumer, KafkaProducer  # kafka-python

    exit_on_sigterm()
    servers = args.bootstrap.split(",")
    producer = KafkaProducer(
        bootstrap_servers=servers,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=50,
        compression_type="gzip",
        # Wait for every in-sync copy, and let a retry after a broker failure not add a second one
        acks="all",
        enable_idempotence=True,
    )
    partitions = sorted(producer.partitions_for(args.topic))
    consumer = KafkaConsumer(bootstrap_servers=servers, group_id=None, enable_auto_commit=False)
    last_closed, ended = last_closed_days(consumer, args.topic)
    end = args.end or args.start
    check_range(args.start, end)
    resume = replay_schedule.resume_day(last_closed)
    days = days_between(effective_start(args.start, resume), end)
    if days and ended:
        # the end marker moved the stream's watermark 48 h past the last day: the new days would be dropped
        raise SystemExit(f"{args.topic} ends with a finished run (end marker {MARKER}): the streaming job would "
                         "drop the next days as too late. Reset first: bash k8s/demo.sh reset")
    if not days:
        logger.info("Nothing left to replay: every day up to %s is closed on every partition", end)
        after = closing_marker(resume, end, ended)
        if after and not args.no_marker:  # a run stopped between its last close and its marker
            send(producer, args.topic, [(Delivery(after, None, MARKER, marker(after)), None, None)])
        return

    faults = {"late_fraction": args.late_fraction, "late_minutes": args.late_minutes,
              "duplicate_fraction": args.duplicate_fraction, "seed": args.seed}

    def load(day):
        return replay_schedule.day_deliveries(day_events(args.master, day), day, **faults)

    counts, flights, clamped = {}, 0, 0
    for day in days:
        events, moved = read_day(args.master, day)
        counts[day] = len(replay_schedule.day_deliveries(events, day, **faults))
        flights += sum("bts" in e.message for e in events)
        clamped += moved
    messages = sum(counts.values())
    if not messages:
        raise SystemExit("No flights in that date range")
    logger.info("Replaying %d flights (%s to %s) as %d messages to %s, %d final events clamped",
                flights, days[0], end, messages, args.topic, clamped)

    last = [None]

    def tracked(records):
        for record in records:
            if record[0] is not None:
                last[0] = record[0].at
            yield record

    horizon = dt.timedelta(minutes=args.late_minutes + 120)
    deliveries = replay_schedule.merge_days(days, load, horizon)
    # a run killed between the closes of a day left some partitions closed for it: skip those
    records = tracked(replay_schedule.with_closes(deliveries, counts, partitions, already=last_closed,
                                                  partition_of=key_partitioner(producer, partitions)))
    pacer = None
    if args.speed or args.rate:
        pacer = replay_schedule.Pacer(args.speed, args.rate, args.fast_until,
                                      dt.datetime.combine(days[0], dt.time()), time.monotonic())
    run = {"topic": args.topic, "start": days[0], "end": end, "requested_start": args.start,
           "speed": args.speed, "fast_until": args.fast_until, "rate": args.rate, "seed": args.seed,
           "late_fraction": args.late_fraction, "late_minutes": args.late_minutes,
           "duplicate_fraction": args.duplicate_fraction, "marker": not args.no_marker,
           "offsets_before": end_offsets(consumer, args.topic),
           "started": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")}
    report = progress_file(args.progress, flights, messages, run) if args.progress else None
    seconds = send(producer, args.topic, records, pacer, report)
    if not args.no_marker:
        end_marker = marker(last[0])
        send(producer, args.topic, [(Delivery(last[0], None, MARKER, end_marker), None, None)])
    if report:  # every message is acknowledged here: the topic grew by exactly what was sent
        report(messages, finished=dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
               offsets_after=end_offsets(consumer, args.topic))
    consumer.close()
    logger.info("Sent %d messages in %.1f s (%.0f per second)", messages, seconds, messages / max(seconds, 1e-9))


if __name__ == "__main__":
    main()
