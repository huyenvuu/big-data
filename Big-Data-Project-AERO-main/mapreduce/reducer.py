#!/usr/bin/env python3
"""Hadoop Streaming reducer (and combiner): add up the counts of each date.

Input: lines "date <TAB> counts" from mapper.py, sorted by date.

  python3 reducer.py           final output, the columns of batch_daily:
                               date, flights, cancelled, diverted, departures, dep_delayed15,
                               avg_dep_delay_minutes, cancelled_carrier, cancelled_weather,
                               cancelled_nas, cancelled_security  (tab separated)
  python3 reducer.py combine   partial sums in the mapper's format, used as the combiner:
                               it adds up the lines of one map task before they cross the
                               network, which is allowed because sums can be split and re-added.
"""

import sys

FIELDS = ["flights", "cancelled", "diverted", "departures", "dep_delayed15", "delay_sum", "delay_count",
          "cancelled_carrier", "cancelled_weather", "cancelled_nas", "cancelled_security"]
OUTPUT = ["flight_date", "flights", "cancelled", "diverted", "departures", "dep_delayed15", "avg_dep_delay_minutes",
          "cancelled_carrier", "cancelled_weather", "cancelled_nas", "cancelled_security"]
DELAY_SUM = FIELDS.index("delay_sum")
DELAY_COUNT = FIELDS.index("delay_count")


def parse(values):
    return [float(v) if i == DELAY_SUM else int(v) for i, v in enumerate(values.split(","))]


def partial(date, totals):
    return date + "\t" + ",".join(repr(v) if i == DELAY_SUM else str(v) for i, v in enumerate(totals))


def final(date, totals):
    count = totals[DELAY_COUNT]
    average = "" if count == 0 else repr(totals[DELAY_SUM] / count)  # AVG of no values is null
    counts = [str(v) for i, v in enumerate(totals) if i not in (DELAY_SUM, DELAY_COUNT)]
    return "\t".join([date] + counts[:5] + [average] + counts[5:])


def reduce_lines(lines, combine=False):
    """Yield one output line per date. Lines must be sorted by date, as Hadoop gives them."""
    emit = partial if combine else final
    current, totals = None, None
    for line in lines:
        line = line.rstrip("\r\n")
        if not line:
            continue
        date, values = line.split("\t", 1)
        counts = parse(values)
        if date != current:
            if current is not None:
                yield emit(current, totals)
            current, totals = date, counts
        else:
            totals = [a + b for a, b in zip(totals, counts)]
    if current is not None:
        yield emit(current, totals)


def main():
    combine = len(sys.argv) > 1 and sys.argv[1] == "combine"
    for out in reduce_lines(sys.stdin, combine):
        sys.stdout.write(out + "\n")


if __name__ == "__main__":
    main()
