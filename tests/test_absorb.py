import datetime as dt
import json

import pyarrow as pa
import pytest

from batch import absorb, ingest_history
from streaming import replay_events


def bts(day, number, cancelled=0.0, dep_delay=20.0, arr_delay=25.0):
    """One BTS row in the columns of the master dataset."""
    row = {f.name: None for f in ingest_history.SCHEMA}
    row.update({
        "Year": day.year, "Month": day.month, "DayofMonth": day.day, "DayOfWeek": day.isoweekday(),
        "FlightDate": day, "Reporting_Airline": "AA", "Tail_Number": "N101AA",
        "Flight_Number_Reporting_Airline": str(number), "Origin": "JFK", "Dest": "LAX",
        "CRSDepTime": 800, "CRSArrTime": 1130, "CRSElapsedTime": 390.0, "Distance": 2475.0,
        "Cancelled": cancelled, "Diverted": 0.0,
        "DepDelay": None if cancelled else dep_delay, "ArrDelay": None if cancelled else arr_delay,
    })
    return row


def archive(spark, path, rows, closes, duplicate_first=False):
    """What batch.archiver writes for the replay of `rows`: every lifecycle message, then the closes."""
    messages = [e.message for r in rows for e in replay_events.lifecycle(r)[0]]
    if duplicate_first:
        messages.append(messages[1])  # the replay may send a message twice on purpose
    records = [(json.dumps(m), "aviation.replay", 0, i) for i, m in enumerate(messages)]
    records += [(json.dumps(replay_events.day_closed(day, p)), "aviation.replay", p, 1000 + i)
                for i, (day, p) in enumerate(closes)]
    records.append(records[0])  # Kafka delivered a message twice: same offset
    df = spark.createDataFrame(records, "value string, topic string, partition int, offset long")
    df.write.mode("overwrite").parquet(str(path))
    return str(path)


def write_bts_month(history, year, month, rows):
    table = pa.Table.from_pylist(rows, schema=ingest_history.SCHEMA)
    ingest_history._write_month(str(history), year, month, table, "bts")


def test_closed_days_become_a_month_of_history(spark, tmp_path):
    history = tmp_path / "history"
    write_bts_month(history, 2026, 6, [bts(dt.date(2026, 6, 30), 1)])
    rows = [bts(dt.date(2026, 7, 1), 10), bts(dt.date(2026, 7, 1), 11, cancelled=1.0),
            bts(dt.date(2026, 7, 2), 12), bts(dt.date(2026, 7, 3), 13)]
    raw = archive(spark, tmp_path / "raw", rows,
                  closes=[(dt.date(2026, 7, 1), 0), (dt.date(2026, 7, 1), 1),
                          (dt.date(2026, 7, 2), 0), (dt.date(2026, 7, 2), 1)],
                  duplicate_first=True)

    written = absorb.absorb(spark, raw, str(history), master_end=dt.date(2026, 6, 30))

    # Day 3 is not closed on every partition; duplicates and departed messages add no row
    assert written == {"2026_07": 3}
    manifest = json.loads((history / "manifest" / "2026_07.json").read_text())
    assert manifest["source"] == "stream" and manifest["through"] == "2026-07-02"
    assert manifest["complete"] is False
    # The batch views read every month the same way: one schema across BTS and absorbed files
    flights = spark.read.parquet(str(history / "flights"))
    assert flights.schema == absorb.history_schema()
    assert flights.count() == 4
    july = flights.filter("Month = 7").orderBy("Flight_Number_Reporting_Airline").collect()
    assert [r["Flight_Number_Reporting_Airline"] for r in july] == ["10", "11", "12"]
    assert [r["Cancelled"] for r in july] == [0.0, 1.0, 0.0]
    assert july[0]["ArrDelay"] == 25.0 and july[0]["FlightDate"] == dt.date(2026, 7, 1)

    # Again with nothing new: the same month, the same rows
    assert absorb.absorb(spark, raw, str(history), master_end=dt.date(2026, 6, 30)) == {"2026_07": 3}
    assert spark.read.parquet(str(history / "flights")).count() == 4


def test_a_boundary_the_archive_has_not_closed_is_refused(spark, tmp_path):
    raw = archive(spark, tmp_path / "raw", [bts(dt.date(2026, 7, 1), 10)], closes=[(dt.date(2026, 7, 1), 0)])
    with pytest.raises(SystemExit):
        absorb.absorb(spark, raw, str(tmp_path / "history"), boundary=dt.date(2026, 7, 2),
                      master_end=dt.date(2026, 6, 30))


def test_days_of_the_master_and_bts_months_are_left_alone(spark, tmp_path):
    history = tmp_path / "history"
    write_bts_month(history, 2026, 7, [bts(dt.date(2026, 7, 1), 99)])
    raw = archive(spark, tmp_path / "raw", [bts(dt.date(2026, 6, 30), 1), bts(dt.date(2026, 7, 1), 10)],
                  closes=[(dt.date(2026, 7, 1), 0)])
    absorb.absorb(spark, raw, str(history), master_end=dt.date(2026, 6, 30))
    assert json.loads((history / "manifest" / "2026_07.json").read_text())["source"] == "bts"
    assert not (history / "flights" / "2026_06.parquet").exists()
    assert spark.read.parquet(str(history / "flights")).count() == 1


def test_a_topic_recreated_by_a_reset_reuses_offsets_without_losing_flights(spark, tmp_path):
    # Before and after `k8s/demo.sh reset` the topic starts at offset 0: two different flights share
    # (topic, partition, offset) in the archive, and both must become rows
    first = archive(spark, tmp_path / "before", [bts(dt.date(2026, 7, 1), 10)], closes=[(dt.date(2026, 7, 1), 0)])
    second = archive(spark, tmp_path / "after", [bts(dt.date(2026, 7, 1), 11)], closes=[(dt.date(2026, 7, 1), 0)])
    raw = tmp_path / "raw"
    spark.read.parquet(first).unionByName(spark.read.parquet(second)).write.parquet(str(raw))
    history = tmp_path / "history"
    assert absorb.absorb(spark, str(raw), str(history), master_end=dt.date(2026, 6, 30)) == {"2026_07": 2}


def test_without_a_master_end_every_closed_day_is_absorbed(spark, tmp_path):
    raw = archive(spark, tmp_path / "raw", [bts(dt.date(2024, 7, 19), 10)], closes=[(dt.date(2024, 7, 19), 0)])
    assert absorb.absorb(spark, raw, str(tmp_path / "history"), master_end=None) == {"2024_07": 1}
    assert absorb.date_or_none("") is None and absorb.date_or_none("None") is None


def test_a_month_absorbed_whole_is_not_written_again(spark, tmp_path):
    history = tmp_path / "history"
    rows = [bts(dt.date(2026, 7, 31), 10), bts(dt.date(2026, 8, 1), 11)]
    closes = [(dt.date(2026, 7, 31), 0), (dt.date(2026, 8, 1), 0)]
    raw = archive(spark, tmp_path / "raw", rows, closes)
    end = dt.date(2026, 6, 30)

    assert absorb.absorb(spark, raw, str(history), master_end=end) == {"2026_07": 1, "2026_08": 1}
    july = json.loads((history / "manifest" / "2026_07.json").read_text())
    assert july["complete"] is True and july["through"] == "2026-07-31"

    # The next cycle writes only August, which is not whole yet
    assert absorb.absorb(spark, raw, str(history), master_end=end) == {"2026_08": 1}
    assert json.loads((history / "manifest" / "2026_07.json").read_text()) == july
    assert spark.read.parquet(str(history / "flights")).count() == 2
    # --rebuild writes it again
    assert absorb.absorb(spark, raw, str(history), master_end=end, rebuild=True) == {"2026_07": 1, "2026_08": 1}
