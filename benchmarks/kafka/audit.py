"""Read a whole replay topic and check it against what the replay says it sent.

    python -m benchmarks.kafka.audit --bootstrap kafka:9092 --topic aviation.replay \
        --progress /shared/stream/replay.json

Prints one JSON object: messages per event type, distinct event ids, ids seen more than once,
day_closed markers per (day, partition), messages that came after their day's close, flights whose
final event came before their departed, and, with --progress, whether the topic grew by exactly what
the run sent. --strict exits 1 on a message after its day's close, a close sent twice, a final
event ahead of its departure, a topic that grew by more or less than the last run sent (messages,
closes, end marker), or an id seen twice when that run sent no duplicate on purpose. The topic holds
every run since the last reset; the progress file describes the last one.
"""
import argparse
import collections
import json
import os

from kafka import KafkaConsumer, TopicPartition

DAY_CLOSED = "day_closed"
FINAL = ("landed", "diverted")  # what follows a departed (a cancelled flight has no departed)


def audit(records):
    """records: (partition, value dict) in partition order. The counts of one topic."""
    types = collections.Counter()
    ids = collections.Counter()
    closes = collections.Counter()
    after_close = 0
    closed = collections.defaultdict(set)
    finals = set()  # flights whose final event was seen (event_id = flight key|CRSDepTime|type)
    out_of_order = 0
    for partition, value in records:
        kind = value.get("event_type")
        types[kind or "other"] += 1
        if kind == DAY_CLOSED:
            closes[(value["day"], partition)] += 1
            closed[partition].add(value["day"])
            continue
        if value.get("event_id"):
            ids[value["event_id"]] += 1
            flight = value["event_id"].rsplit("|", 1)[0]
            if kind in FINAL:
                finals.add(flight)
            elif kind == "departed" and flight in finals and ids[value["event_id"]] == 1:
                out_of_order += 1  # a resent copy after the final event is a duplicate, not this
        if value.get("flight_date") in closed[partition]:
            after_close += 1
    return {
        "types": dict(types),
        "distinct_ids": len(ids),
        "repeated_ids": sum(1 for n in ids.values() if n > 1),
        "closes": len(closes),
        "closes_repeated": sum(1 for n in closes.values() if n > 1),
        "after_close": after_close,
        "final_before_departed": out_of_order,
    }


def violations(result):
    """What breaks the replay's promise to the stream job. Repeated ids do not: they are allowed."""
    found = []
    if result["after_close"]:
        found.append(f"{result['after_close']} message(s) came after their day's day_closed")
    if result["closes_repeated"]:
        found.append(f"{result['closes_repeated']} day_closed marker(s) sent twice")
    if result.get("final_before_departed"):
        found.append(f"{result['final_before_departed']} flight(s) had their final event before their departed")
    if result.get("growth_checked") is False:
        found.append("the progress file does not say what the last attempt sent: growth not checked")
    expected = result.get("expected_growth")
    if expected is not None and result.get("topic_grew_by") != expected:
        found.append(f"the topic grew by {result.get('topic_grew_by')} during the last run, which sent {expected}")
    if result.get("duplicates_sent") is False and result["repeated_ids"]:
        found.append(f"{result['repeated_ids']} id(s) are in the topic more than once, with no duplicate sent on purpose")
    return found


def with_progress(result, progress):
    """Add what the last run says it sent, to compare with the topic."""
    result["sent"] = progress["sent"]
    if "offsets_after" in progress:
        result["topic_grew_by"] = grew_by(progress)
    if "closes_sent" in progress and "offsets_after" in progress:
        result["expected_growth"] = progress["sent"] + progress["closes_sent"] + int(progress["marker_sent"])
    else:  # a killed attempt's file, or one from before these fields: --strict says so instead of passing
        result["growth_checked"] = False
    run = progress.get("run", {})
    if "duplicate_fraction" in run:
        result["duplicates_sent"] = run["duplicate_fraction"] > 0
    return result


def grew_by(progress):
    """Messages the topic gained during the run, from the offsets the replay recorded."""
    before, after = progress["run"]["offsets_before"], progress["offsets_after"]
    return sum(after.values()) - sum(before.get(p, 0) for p in after)


def read_topic(consumer, topic, idle_polls=30):
    """Every record, partition by partition. Raises after `idle_polls` empty polls in a row, so a
    broker that stops answering fails the task instead of holding it (and the DAG) forever."""
    for p in sorted(consumer.partitions_for_topic(topic)):
        tp = TopicPartition(topic, p)
        consumer.assign([tp])
        consumer.seek(tp, consumer.beginning_offsets([tp])[tp])  # seek_to_beginning spins in kafka-python 2.2.15
        end = consumer.end_offsets([tp])[tp]
        idle = 0
        while consumer.position(tp) < end:
            batch = consumer.poll(timeout_ms=2000).get(tp, [])
            idle = 0 if batch else idle + 1
            if idle >= idle_polls:
                raise RuntimeError(f"{topic}[{p}]: nothing read for {idle_polls} polls at offset {consumer.position(tp)} of {end}")
            for r in batch:
                yield p, json.loads(r.value)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default="aviation.replay")
    parser.add_argument("--progress", help="The replay's --progress file, to compare with what it sent")
    parser.add_argument("--strict", action="store_true", help="Exit 1 on any of the violations above")
    args = parser.parse_args()
    consumer = KafkaConsumer(bootstrap_servers=args.bootstrap.split(","), group_id=None, enable_auto_commit=False)
    result = audit(read_topic(consumer, args.topic))
    consumer.close()
    if args.progress:
        with open(args.progress, encoding="utf-8") as f:
            result = with_progress(result, json.load(f))
    print(json.dumps(result))
    problems = violations(result)
    if args.strict and problems:
        raise SystemExit("; ".join(problems))


if __name__ == "__main__":
    main()
