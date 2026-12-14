"""Real replay messages, one per line, for kafka-producer-perf-test --payload-file.

Random bytes would make compression meaningless, so the throughput runs send real messages.

    python -m benchmarks.kafka.payload --master /data/history --day 2024-07-15 --limit 20000 > payload.txt
"""
import argparse
import datetime as dt
import json
import sys

from streaming.replay import read_day


def lines(events, limit):
    """The messages of the first `limit` events as single-line JSON."""
    for event in events[:limit]:
        yield json.dumps(event.message)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--master", required=True)
    parser.add_argument("--day", required=True, type=dt.date.fromisoformat)
    parser.add_argument("--limit", type=int, default=20000)
    args = parser.parse_args()
    events, _ = read_day(args.master, args.day)
    for line in lines(events, args.limit):
        sys.stdout.write(line + "\n")


if __name__ == "__main__":
    main()
