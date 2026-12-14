"""How far the streaming queries are behind the topic, in messages per partition.

The Spark Kafka source does not commit offsets to Kafka, so `kafka-consumer-groups` cannot show
its lag. The offsets it has processed are in its checkpoint instead: `offsets/<batch>` holds what
a micro-batch reads up to, and `commits/<batch>` marks the batch as done. The lag of a partition
is the end offset of the topic minus the offset of the last committed batch.

    python -m streaming.lag --checkpoint /shared/stream/checkpoint --topic aviation.replay

With HDFS=1 the checkpoint is on HDFS: copy it to a local folder of the pod that runs this
first (`hdfs dfs -get`), as the hdfs-client pod does not share a folder with spark-client.
"""
import argparse
import json
import os
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition


def parse_offsets(text):
    """An offsets/<batch> file: a version line, a metadata line, then one JSON line per source."""
    found = {}
    for line in text.splitlines()[2:]:
        if line.strip() and line.strip() != "-":  # "-": a source with no offset yet
            for topic, parts in json.loads(line).items():
                found[topic] = {int(p): offset for p, offset in parts.items()}
    return found


def _batches(folder):
    if not folder.is_dir():
        return []
    return sorted(int(f.name) for f in folder.iterdir() if f.name.isdigit())


def processed(query):
    """{topic: {partition: offset}} read by the last batch the query finished; {} before the first."""
    done = _batches(query / "commits")
    if not done:
        return {}
    return parse_offsets((query / "offsets" / str(done[-1])).read_text(encoding="utf-8"))


def queries(checkpoint):
    """The query folders of a checkpoint root, one per streaming query."""
    return sorted(f.name for f in Path(checkpoint).iterdir() if (f / "offsets").is_dir())


def partition_lag(end, beginning, done):
    """Messages still to read per partition. A partition the query has not read yet starts at the
    first offset the topic still keeps (startingOffsets=earliest)."""
    return {p: end[p] - done.get(p, beginning.get(p, 0)) for p in sorted(end)}


def report(consumer, checkpoint, topic):
    tps = [TopicPartition(topic, p) for p in sorted(consumer.partitions_for_topic(topic) or ())]
    end = {tp.partition: o for tp, o in consumer.end_offsets(tps).items()}
    beginning = {tp.partition: o for tp, o in consumer.beginning_offsets(tps).items()}
    result = {}
    for name in queries(checkpoint):
        done = processed(Path(checkpoint) / name).get(topic, {})
        parts = partition_lag(end, beginning, done)
        result[name] = {"partitions": parts, "total": sum(parts.values())}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--checkpoint", required=True, help="Root folder with one subfolder per query")
    parser.add_argument("--topic", default="aviation.replay")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    args = parser.parse_args()
    consumer = KafkaConsumer(bootstrap_servers=args.bootstrap)
    try:
        print(json.dumps(report(consumer, args.checkpoint, args.topic), indent=2))
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
