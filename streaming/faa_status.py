"""What the FAA reports right now, from Kafka (aviation.faa) to a small JSON file for the dashboard.

aviation_stack/faa_poller.py sends each item once and then, with every update, a snapshot of the ids
still in force. This reads the topic, takes the newest snapshot, and writes its items in words:

  {"update_time": ..., "polled_at": ..., "missing": 0,
   "items": [{"airport", "problem", "detail", "reason", "until", "airlines", "faa_text"}, ...]}

Most "airport closures" only keep some aircraft out (private ones without permission, for example);
airlines is false for those. missing counts items in force whose message Kafka has already deleted.

Usage:
  python -m streaming.faa_status --output out/faa/status.json               # once
  python -m streaming.faa_status --output /shared/faa/status.json --watch 60
"""

import argparse
import json
import logging
import os
import re
import time

logger = logging.getLogger("faa_status")

TOPIC = "aviation.faa"
PROBLEMS = {
    "Ground Delay Programs": "Flights held at departure",
    "Ground Stop Programs": "Ground stop",
    "Airspace Flow Programs": "Airspace limit",
}


def describe(item):
    """One faa_status message in words."""
    fields, category = item["fields"], item["category"]
    faa_text = fields.get("Reason", "")
    row = {"airport": item["airport"], "problem": PROBLEMS.get(category, category), "detail": "", "reason": faa_text,
           "until": (fields.get("Reopen") or fields.get("End_Time") or "").rstrip("."), "airlines": True, "faa_text": faa_text}
    if category == "Airport Closures":
        daily = re.search(r"CLSD DLY (\d\d)(\d\d)-(\d\d)(\d\d)", faa_text)
        row["airlines"] = "CLSD TO " not in faa_text  # "closed to" some aircraft, open to the others
        row["problem"] = "Closed" if row["airlines"] else "Closed to some aircraft"
        if daily:
            row["problem"] = "Closed at set hours"
            row["detail"] = "every day {}:{}-{}:{} UTC".format(*daily.groups())
        row["reason"] = ""  # the notice itself, which gives no cause
    elif "Arrival_Departure@Type" in fields:
        row["problem"] = f"{fields['Arrival_Departure@Type']} delays"
        row["detail"] = f"{fields.get('Arrival_Departure.Min', '?')} to {fields.get('Arrival_Departure.Max', '?')}"
        if fields.get("Arrival_Departure.Trend"):
            row["detail"] += f", {fields['Arrival_Departure.Trend'].lower()}"
    elif "Avg" in fields or "Max" in fields:
        row["detail"] = ", ".join(f"{word} {fields[key]}" for word, key in (("average", "Avg"), ("up to", "Max")) if key in fields)
    # WX is the FAA's word for weather: "TM Initiatives:SWAP:WX"
    if re.search(r"\bWX\b", row["reason"]):
        row["reason"] = "weather"
    return row


def current(messages):
    """The status file's content from every message of the topic, or None before the first snapshot."""
    snapshots = [m for m in messages if m.get("event_type") == "snapshot"]
    if not snapshots:
        return None
    newest = max(snapshots, key=lambda m: m["update_time"])
    items = {m["event_id"]: m for m in messages if m.get("event_type") == "faa_status"}
    found = [items[i] for i in newest["ids"] if i in items]
    rows = sorted((describe(i) for i in found), key=lambda r: (not r["airlines"], r["airport"] or "", r["problem"]))
    return {"update_time": newest["update_time"], "polled_at": newest["polled_at"],
            "missing": len(newest["ids"]) - len(found), "items": rows}


def read_topic(bootstrap, topic):
    """Every message the topic holds now; it is small, a few for each FAA update."""
    from kafka import KafkaConsumer, TopicPartition

    consumer = KafkaConsumer(bootstrap_servers=bootstrap.split(","), group_id=None, enable_auto_commit=False)
    try:
        partitions = [TopicPartition(topic, p) for p in consumer.partitions_for_topic(topic) or ()]
        if not partitions:
            return []
        consumer.assign(partitions)
        # Not seek_to_beginning: position() then spins for ever before the first poll
        for tp, first in consumer.beginning_offsets(partitions).items():
            consumer.seek(tp, first)
        ends, messages, idle = consumer.end_offsets(partitions), [], 0
        while any(consumer.position(tp) < ends[tp] for tp in partitions):
            polled = consumer.poll(timeout_ms=1000)
            idle = 0 if polled else idle + 1
            if idle >= 10:
                raise RuntimeError(f"{topic} could not be read to its end")
            messages += [json.loads(r.value) for records in polled.values() for r in records]
        return messages
    finally:
        consumer.close()


def write(path, status):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(status, f, indent=2)
    os.replace(path + ".tmp", path)  # a reader never sees half a file


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description="The FAA status in force, from Kafka to a JSON file")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument("--output", required=True, help="JSON file to write")
    parser.add_argument("--watch", type=int, default=0, help="Write it again every so many seconds")
    args = parser.parse_args()
    while True:
        status = current(read_topic(args.bootstrap, args.topic))
        if status:
            write(args.output, status)
            logger.info("%d item(s) in force at %s", len(status["items"]), status["update_time"])
        elif not args.watch:
            raise SystemExit(f"{args.topic} holds no FAA status yet: run aviation_stack/faa_poller.py first")
        if not args.watch:
            return
        time.sleep(args.watch)


if __name__ == "__main__":
    main()
