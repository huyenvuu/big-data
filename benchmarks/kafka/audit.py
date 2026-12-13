"""Read a whole replay topic and check it against what the replay says it sent.

    python -m benchmarks.kafka.audit --bootstrap kafka:9092 --topic aviation.replay \
        --progress /shared/stream/replay.json

Prints one JSON object: messages per event type, distinct event ids, ids seen more than once,
day_closed markers per (day, partition), messages that came after their day's close, and, with
--progress, whether the topic grew by exactly what the run sent. --strict exits 1 on a message
after its day's close or a close sent twice.
"""
import argparse
import collections
import json
import os

from kafka import KafkaConsumer, TopicPartition

DAY_CLOSED = "day_closed"


def audit(records):
    """records: (partition, value dict) in partition order. The counts of one topic."""
    types = collections.Counter()
    ids = collections.Counter()
    closes = collections.Counter()
    after_close = 0
    closed = collections.defaultdict(set)
    for partition, value in records:
        kind = value.get("event_type")
        types[kind or "other"] += 1
        if kind == DAY_CLOSED:
            closes[(value["day"], partition)] += 1
            closed[partition].add(value["day"])
            continue
        if value.get("event_id"):
            ids[value["event_id"]] += 1
        if value.get("flight_date") in closed[partition]:
            after_close += 1
    return {
        "types": dict(types),
        "distinct_ids": len(ids),
        "repeated_ids": sum(1 for n in ids.values() if n > 1),
        "closes": len(closes),
        "closes_repeated": sum(1 for n in closes.values() if n > 1),
        "after_close": after_close,
    }


def violations(result):
    """What breaks the replay's promise to the stream job. Repeated ids do not: they are allowed."""
    found = []
    if result["after_close"]:
        found.append(f"{result['after_close']} message(s) came after their day's day_closed")
    if result["closes_repeated"]:
        found.append(f"{result['closes_repeated']} day_closed marker(s) sent twice")
    return found


def grew_by(progress):
    """Messages the topic gained during the run, from the offsets the replay recorded."""
    before, after = progress["run"]["offsets_before"], progress["offsets_after"]
    return sum(after.values()) - sum(before.get(p, 0) for p in after)


def read_topic(consumer, topic):
    for p in sorted(consumer.partitions_for_topic(topic)):
        tp = TopicPartition(topic, p)
        consumer.assign([tp])
        consumer.seek(tp, consumer.beginning_offsets([tp])[tp])  # seek_to_beginning spins in kafka-python 2.2.15
        end = consumer.end_offsets([tp])[tp]
        while consumer.position(tp) < end:
            for r in consumer.poll(timeout_ms=2000).get(tp, []):
                yield p, json.loads(r.value)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default="aviation.replay")
    parser.add_argument("--progress", help="The replay's --progress file, to compare with what it sent")
    parser.add_argument("--strict", action="store_true", help="Exit 1 when a message follows its day's close")
    args = parser.parse_args()
    consumer = KafkaConsumer(bootstrap_servers=args.bootstrap.split(","), group_id=None, enable_auto_commit=False)
    result = audit(read_topic(consumer, args.topic))
    consumer.close()
    if args.progress:
        with open(args.progress, encoding="utf-8") as f:
            progress = json.load(f)
        result["sent"] = progress["sent"]
        if "offsets_after" in progress:
            result["topic_grew_by"] = grew_by(progress)
    print(json.dumps(result))
    problems = violations(result)
    if args.strict and problems:
        raise SystemExit("; ".join(problems))


if __name__ == "__main__":
    main()
