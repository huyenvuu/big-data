#!/usr/bin/env python3
"""Hadoop Streaming mapper: one CSV line per flight -> one line per flight keyed by its date.

Input (written by mapreduce/export_csv.py, no header, empty field = null):
    FlightDate,Reporting_Airline,Origin,Dest,Cancelled,Diverted,DepDel15,DepDelay,CancellationCode

Output: FlightDate <TAB> the counts of reducer.FIELDS, comma separated. Hadoop sorts the
lines by date between the map and the reduce step, so reducer.py sees each date together.

Computes the same figures as us_bearu_monthly/app/sql/batch_daily.sql, so the two results
can be compared row by row (mapreduce/compare.py).
Plain Python 3 with no packages: it runs inside the Hadoop container.
"""

import sys

# NOTE [THỐNG NHẤT TÊN]: thứ tự cột phải giống COLUMNS trong mapreduce/export_csv.py
COLUMNS = ["FlightDate", "Reporting_Airline", "Origin", "Dest", "Cancelled", "Diverted",
           "DepDel15", "DepDelay", "CancellationCode"]
INDEX = {name: i for i, name in enumerate(COLUMNS)}
CODES = ["A", "B", "C", "D"]  # carrier, weather, national air system, security


def is_one(text):
    return text != "" and float(text) == 1.0


def map_line(line):
    """Return (date, counts) for one CSV line, or None for a line that cannot be read."""
    parts = line.rstrip("\r\n").split(",")
    if len(parts) != len(COLUMNS) or not parts[0]:
        return None
    get = lambda name: parts[INDEX[name]]  # noqa: E731
    try:
        delay = get("DepDelay")
        code = get("CancellationCode")
        counts = [
            1,                                   # flights
            int(is_one(get("Cancelled"))),       # cancelled
            int(is_one(get("Diverted"))),        # diverted
            int(get("DepDel15") != ""),          # departures: COUNT(DepDel15) counts non-null values
            int(is_one(get("DepDel15"))),        # dep_delayed15
            float(delay) if delay else 0.0,      # sum of DepDelay, for the average
            int(delay != ""),                    # number of DepDelay values, for the average
        ] + [int(code == c) for c in CODES]
    except ValueError:
        return None
    return get("FlightDate"), counts


def main():
    bad = 0
    for line in sys.stdin:
        mapped = map_line(line)
        if mapped is None:
            bad += 1
            continue
        date, counts = mapped
        sys.stdout.write(date + "\t" + ",".join(str(v) for v in counts) + "\n")
    if bad:
        # Shown as a counter of the job in Hadoop's output
        sys.stderr.write("reporter:counter:aero,bad_lines,%d\n" % bad)


if __name__ == "__main__":
    main()
