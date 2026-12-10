"""The MapReduce job (mapper, combiner, reducer) against the batch_daily SQL that Spark runs."""

import datetime as dt

from batch import fs
from mapreduce import mapper, reducer
from mapreduce.compare import MR_SCHEMA, differences
from us_bearu_monthly.app import serving_layer

# FlightDate,Reporting_Airline,Origin,Dest,Cancelled,Diverted,DepDel15,DepDelay,CancellationCode
LINES = [
    "2024-07-19,DL,ATL,JFK,0.0,0.0,1.0,45.0,",
    "2024-07-19,DL,ATL,JFK,1.0,0.0,,,A",
    "2024-07-19,AA,JFK,ATL,0.0,1.0,0.0,-3.0,",
    "2024-07-20,UA,ORD,SFO,1.0,0.0,,,B",
    "2024-07-20,UA,ORD,SFO,0.0,0.0,0.0,2.0,",
    "not,a,flight",
]


def run_job(lines, combine_groups=None):
    """What Hadoop does: map, optionally combine parts separately, sort by key, reduce."""
    mapped = [m for m in (mapper.map_line(line) for line in lines) if m]
    out = [f"{d}\t" + ",".join(str(v) for v in c) for d, c in mapped]
    if combine_groups:  # each map task combines its own share
        out = [line for part in combine_groups(out) for line in reducer.reduce_lines(sorted(part), combine=True)]
    return list(reducer.reduce_lines(sorted(out)))


def test_counts_per_day():
    result = [line.split("\t") for line in run_job(LINES)]
    assert result[0] == ["2024-07-19", "3", "1", "1", "2", "1", repr(21.0), "1", "0", "0", "0"]
    assert result[1] == ["2024-07-20", "2", "1", "0", "1", "0", repr(2.0), "0", "1", "0", "0"]


def test_combiner_does_not_change_the_result():
    split = lambda lines: [lines[::2], lines[1::2]]  # noqa: E731
    assert run_job(LINES, split) == run_job(LINES)


def test_a_day_without_any_delay_value_has_no_average():
    line = run_job(["2024-07-21,UA,ORD,SFO,1.0,0.0,,,B"])[0]
    assert line.split("\t")[6] == ""


def test_same_as_spark_batch_daily(spark):
    rows = []
    for line in LINES[:-1]:
        p = [v if v != "" else None for v in line.split(",")]
        rows.append((dt.date.fromisoformat(p[0]), p[1], p[2], p[3], float(p[4]), float(p[5]),
                     float(p[6]) if p[6] else None, float(p[7]) if p[7] else None, p[8]))
    spark.createDataFrame(rows, (
        "FlightDate date, Reporting_Airline string, Origin string, Dest string, Cancelled double, "
        "Diverted double, DepDel15 double, DepDelay double, CancellationCode string"
    )).createOrReplaceTempView("mr_test_input")
    by_spark = spark.sql(serving_layer.render("batch_daily", {"flights": "mr_test_input"}))

    mr_rows = []
    for line in run_job(LINES):
        p = line.split("\t")
        mr_rows.append((dt.date.fromisoformat(p[0]), *map(int, p[1:6]), float(p[6]) if p[6] else None, *map(int, p[7:])))
    by_mr = spark.createDataFrame(mr_rows, MR_SCHEMA)
    assert differences(by_mr, by_spark).count() == 0


def test_paths():
    assert fs.is_remote("hdfs://namenode:8020/views")
    assert not fs.is_remote("/shared/serving")
    assert fs.join("hdfs://nn:8020/views", "batch_daily") == "hdfs://nn:8020/views/batch_daily"
