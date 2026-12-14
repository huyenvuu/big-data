"""K1: facts about the months the replay sends, read before trusting the replay's design on them.

For the flights of a date range (the holdout months), with the replay's own event code:
- whether the flight key (airline+number|date|origin) and the event_id are unique;
- how evenly the messages spread over the partitions (Kafka's murmur2), keyed by flight as the
  replay does, or by departure airport as before;
- how many arrivals the old "earlier than the departure means next day" rule put on the wrong day
  (F6), and how many final events had to be clamped after their own departure;
- how long after the end of its flight date the last message of a flight is sent (day D can be
  closed only then), and how long before its start the first one is (replay_schedule.merge_days
  loads day D only `horizon` before its midnight);
- the busiest day, which sets the message rate at a given --speed.

Usage:
  python -m benchmarks.kafka.check_replay_data --master out/holdout --start 2026-07-01 --end 2026-09-30
"""
import argparse
import collections
import datetime as dt
import json

import pyarrow as pa
import pyarrow.compute as pc

from streaming.replay import days_between, month_table
from streaming.replay_events import arrival_label, clock, flight_key, lifecycle


def partition(key, partitions):
    """The partition the Kafka clients give a key: toPositive(murmur2(utf-8 bytes)) % partitions."""
    from kafka.partitioner.default import murmur2

    return (murmur2(key.encode("utf-8")) & 0x7FFFFFFF) % partitions


def old_arrival(day, dep_hhmm, arr_hhmm):
    """The scheduled arrival as the replay computed it before F6."""
    arrival = clock(day, arr_hhmm)
    return arrival + dt.timedelta(days=1) if arrival < clock(day, dep_hhmm) else arrival


def percentile(values, share):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(share * len(ordered)))] if ordered else None


def check(rows, partitions=3):
    flights = skipped = clamped = f6 = 0
    keys, event_ids = collections.Counter(), collections.Counter()
    by_flight, by_airport = [0] * partitions, [0] * partitions
    per_day, after_day, before_day = collections.Counter(), [], []
    for row in rows:
        if row["CRSDepTime"] is None:  # the replay skips these too
            skipped += 1
            continue
        flights += 1
        key = flight_key(row)
        keys[key] += 1
        events, moved = lifecycle(row)
        clamped += moved
        for event in events:
            event_ids[event.message["event_id"]] += 1
            by_flight[partition(key, partitions)] += 1
            by_airport[partition(row["Origin"], partitions)] += 1
            per_day[row["FlightDate"]] += 1
        midnight = dt.datetime.combine(row["FlightDate"], dt.time())
        before_day.append((midnight - min(e.at for e in events)).total_seconds() / 60)
        after_day.append((max(e.at for e in events) - midnight - dt.timedelta(days=1)).total_seconds() / 60)
        if row["CRSArrTime"] is not None:
            new = arrival_label(row["FlightDate"], row["CRSDepTime"], row["CRSArrTime"], row["CRSElapsedTime"])
            f6 += new != old_arrival(row["FlightDate"], row["CRSDepTime"], row["CRSArrTime"])
    busiest = max(per_day.items(), key=lambda kv: kv[1]) if per_day else (None, 0)
    return {
        "flights": flights,
        "skipped_without_departure_time": skipped,
        "messages": sum(by_flight),
        "duplicate_keys": sum(1 for n in keys.values() if n > 1),
        "duplicate_event_ids": sum(1 for n in event_ids.values() if n > 1),
        "partitions_by_flight": by_flight,
        "partitions_by_airport": by_airport,
        "f6_old_rule_wrong": f6,
        "clamped": clamped,
        "first_before_day_max_minutes": max(before_day) if before_day else None,
        "final_after_day_max_minutes": max(after_day) if after_day else None,
        "final_after_day_p999_minutes": percentile(after_day, 0.999),
        "busiest_day": str(busiest[0]),
        "busiest_day_messages": busiest[1],
    }


def rows_between(master, start, end):
    for day in days_between(start, end):
        table = month_table(master, day.year, day.month)
        yield from table.filter(pc.equal(table["FlightDate"], pa.scalar(day, pa.date32()))).to_pylist()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--master", required=True, help="Folder in the master's layout (flights/, manifest/)")
    parser.add_argument("--start", type=dt.date.fromisoformat, required=True)
    parser.add_argument("--end", type=dt.date.fromisoformat, required=True)
    parser.add_argument("--partitions", type=int, default=3)
    args = parser.parse_args()
    result = check(rows_between(args.master, args.start, args.end), args.partitions)
    print(json.dumps({"master": args.master, "start": str(args.start), "end": str(args.end), **result}))


if __name__ == "__main__":
    main()
