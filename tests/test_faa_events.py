"""batch.faa_events on messages made by the poller's own code from the FAA sample document."""
import datetime as dt
import json
from pathlib import Path

import pytest

from aviation_stack import faa_poller
from batch import faa_events

SAMPLE = (Path(__file__).parent / "fixtures" / "faa_nas_status.xml").read_text(encoding="utf-8")

T1 = dt.datetime(2026, 12, 11, 3, 53, 17, tzinfo=dt.timezone.utc)  # Update_Time of the sample
T2 = T1 + dt.timedelta(hours=2)  # the SFO ground delay program is gone
T3 = dt.datetime(2026, 12, 12, 1, 0, tzinfo=dt.timezone.utc)  # a snapshot of the next day closes 12-11


def archive(spark, path):
    """Three FAA updates as the poller sends them, archived like batch.archiver does."""
    updated, items = faa_poller.parse_status(SAMPLE)
    assert updated == T1
    later = [i for i in items if i["airport"] != "SFO"]
    values, known = [], frozenset()
    for when, current in ((T1, items), (T2, later), (T3, later)):
        sent = [v for _, v in faa_poller.messages(when, current, when, known)]
        values += sent
        known = faa_poller.state_of(sent[-1]).ids
    values.append(values[0])  # a message Kafka delivered twice
    rows = [(json.dumps(v), "aviation.faa", 0, i) for i, v in enumerate(values)]
    spark.createDataFrame(rows, "value string, topic string, partition int, offset long").write.parquet(str(path))
    return str(path)


@pytest.fixture
def views(spark, tmp_path):
    counts = faa_events.build(spark, archive(spark, tmp_path / "raw"), str(tmp_path / "views"))
    events = {(r["airport"], r["kind"], r["reason"][:12]): r.asDict()
              for r in spark.read.parquet(str(tmp_path / "views" / "faa_events")).collect()}
    daily = {r["airport"]: r.asDict() for r in spark.read.parquet(str(tmp_path / "views" / "faa_airport_daily")).collect()}
    return counts, events, daily


def test_each_item_is_one_event_with_its_life(views):
    counts, events, _ = views
    assert counts["faa_events"] == 9  # 1 ground delay program, 8 closures; the repeated message adds none
    sfo = events[("SFO", "ground_delay", "low ceilings")]
    assert (sfo["avg_delay_minutes"], sfo["max_delay_minutes"]) == (45, 104)
    assert sfo["active"] is False and sfo["ended_at"] == T2.replace(tzinfo=None)
    assert sfo["hours"] == pytest.approx(2.0)
    sna = next(e for k, e in events.items() if k[0] == "SNA")
    assert sna["kind"] == "closure" and sna["active"] is True and sna["ended_at"] is None


def test_closures_to_some_aircraft_are_kept_apart(views):
    _, events, _ = views
    kinds = {k[0]: k[1] for k in events}
    assert kinds["LAX"] == kinds["EWR"] == kinds["HNL"] == "closure_partial"
    assert kinds["SNA"] == "closure"


def test_the_daily_view_covers_closed_days_only(views):
    counts, _, daily = views
    # T3 is on 12-12, so 12-11 is closed and 12-12 is not written
    assert {r["flight_date"] for r in daily.values()} == {dt.date(2026, 12, 11)}
    assert daily["SFO"]["ground_delay_hours"] == pytest.approx(2.0)
    assert daily["SFO"]["max_delay_minutes"] == 104
    # SNA closed from the first poll to the end of the day
    assert daily["SNA"]["closure_hours"] == pytest.approx((24 * 3600 - (3 * 3600 + 53 * 60 + 17)) / 3600, abs=1e-3)
    assert daily["SNA"]["ground_delay_hours"] == 0.0
    assert daily["HNL"]["items"] == 2  # two NOTAMs at one airport


def test_minutes_reads_the_faa_wording(spark):
    texts = [("45 minutes",), ("1 hour and 44 minutes",), ("2 hours",), ("unknown",), (None,)]
    df = spark.createDataFrame(texts, "t string").select(faa_events.minutes("t").alias("m"))
    assert [r["m"] for r in df.collect()] == [45, 104, 120, None, None]
