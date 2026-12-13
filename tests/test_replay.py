import datetime as dt
import json
import os
from unittest.mock import ANY

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from test_replay_events import row as full_row

from batch.ingest_history import SCHEMA
from streaming import replay, replay_events
from streaming.replay_schedule import Delivery, day_deliveries

D = dt.date(2024, 7, 19)
ONE_DAY = dt.timedelta(days=1)


def row(**changes):
    base = {
        "FlightDate": dt.date(2024, 7, 19), "Reporting_Airline": "DL",
        "Flight_Number_Reporting_Airline": "100", "Origin": "ATL", "Dest": "JFK",
        "CRSDepTime": 800, "DepDelay": 20.0, "CRSArrTime": 1015, "ArrDelay": 12.0,
        "Cancelled": 0.0, "Diverted": 0.0,
    }
    return {**base, **changes}


def test_departed_flight_is_timed_by_its_actual_departure():
    moment, message = replay.to_event(row())
    assert moment == dt.datetime(2024, 7, 19, 8, 20)
    assert message["departure"] == {
        "iata": "ATL", "scheduled": "2024-07-19T08:00:00+00:00",
        "actual": "2024-07-19T08:20:00+00:00", "delay": 20,
    }
    assert message["flight"]["iata"] == "DL100"
    assert message["flight_status"] == "landed"


def test_cancelled_flight_is_timed_by_its_schedule():
    moment, message = replay.to_event(row(Cancelled=1.0, DepDelay=None, ArrDelay=None))
    assert moment == dt.datetime(2024, 7, 19, 8, 0)
    assert message["flight_status"] == "cancelled"
    assert message["departure"]["actual"] is None
    assert message["departure"]["delay"] is None


def test_midnight_and_overnight_arrival():
    moment, message = replay.to_event(row(CRSDepTime=2400, DepDelay=0.0, CRSArrTime=130))
    assert moment == dt.datetime(2024, 7, 20, 0, 0)
    assert message["arrival"]["scheduled"] == "2024-07-20T01:30:00+00:00"


def events(n=200):
    start = dt.datetime(2024, 7, 19)
    return [replay_events.Event(start + dt.timedelta(minutes=i), f"K{i}", {"id": i}) for i in range(n)]


def ids(**faults):
    args = {"late_fraction": 0.0, "late_minutes": 90, "duplicate_fraction": 0.0, **faults}
    return [d.message["id"] for d in day_deliveries(events(), D, seed=42, **args)]


def test_delivery_keeps_event_order_without_faults():
    assert ids() == list(range(200))


def test_late_messages_arrive_after_newer_ones():
    sent = ids(late_fraction=0.1, late_minutes=60)
    assert sorted(sent) == list(range(200))
    assert sent != list(range(200))
    assert sent == ids(late_fraction=0.1, late_minutes=60)


def test_duplicates_are_extra_copies():
    sent = ids(duplicate_fraction=0.1)
    assert len(sent) > 200
    assert set(sent) == set(range(200))


def test_a_month_in_hdfs_is_fetched_over_webhdfs(monkeypatch):
    stored = pa.BufferOutputStream()
    pq.write_table(pa.table({"Origin": ["ATL"]}), stored)
    asked = []

    class Response:
        content = stored.getvalue().to_pybytes()

        def raise_for_status(self):
            pass

    def get(address, params, timeout):
        asked.append((address, params["op"]))
        return Response()

    monkeypatch.setattr(replay.requests, "get", get)
    source = replay.month_source("hdfs://namenode.example:8020/history/flights/2024_07.parquet")
    assert pq.read_table(source)["Origin"].to_pylist() == ["ATL"]
    assert asked == [("http://namenode.example:9870/webhdfs/v1/history/flights/2024_07.parquet", "OPEN")]
    assert replay.month_source("/data/history/x.parquet") == "/data/history/x.parquet"


class FakeProducer:
    """Accepts everything, or fails the messages numbered in `refuse`."""

    def __init__(self, refuse=()):
        self.refuse, self.count, self.sent = set(refuse), 0, []

    def send(self, topic, key, value, partition=None):
        self.count += 1
        self.sent.append((key, value, partition))
        failed = self.count in self.refuse

        class Sent:
            def add_errback(self, callback):
                if failed:
                    callback(TimeoutError("no leader"))

        return Sent()

    def flush(self):
        pass

    def partitions_for(self, topic):
        return {0, 1, 2}


def delivery(key="DL1|2024-07-19|ATL"):
    return Delivery(at=dt.datetime(2024, 7, 19, 8), day=D, key=key, message={"departure": {"iata": "ATL"}})


def test_a_message_kafka_refuses_is_reported():
    records = [(delivery(), None, None)] * 10
    with pytest.raises(RuntimeError, match="did not accept 2 messages"):
        replay.send(FakeProducer(refuse=[3, 7]), "topic", records)


def test_progress_file_follows_the_messages_sent(tmp_path):
    path = str(tmp_path / "stream" / "replay.json")
    records = [(delivery(), None, None)] * 12000
    report = replay.progress_file(path, flights=11000, messages=len(records))
    seen = []

    def watched(sent):
        report(sent)
        with open(path, encoding="utf-8") as f:
            seen.append(json.load(f))

    replay.send(FakeProducer(), "topic", records, report=watched)
    assert [s["sent"] for s in seen] == [5000, 10000, 12000]
    assert seen[-1] == {"flights": 11000, "messages": 12000, "sent": 12000}


def test_marker_is_far_in_the_future():
    marker = replay.marker(dt.datetime(2024, 7, 19, 23, 0))
    assert marker["departure"]["iata"] == replay.MARKER
    assert marker["departure"]["actual"].startswith("2024-07-21T23:00")


def test_send_routes_closes_to_their_partition():
    fake = FakeProducer()
    recs = [(delivery("DL1|2024-07-19|ATL"), None, None), (None, replay_events.day_closed(D, 1), 1)]
    replay.send(fake, "t", recs)
    assert fake.sent == [
        ("DL1|2024-07-19|ATL", ANY, None),
        ("day_closed", {"event_type": "day_closed", "day": "2024-07-19", "partition": 1}, 1),
    ]


def write_month(path, rows):
    os.makedirs(path / "flights", exist_ok=True)
    os.makedirs(path / "manifest", exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), path / "flights" / "2024_07.parquet")
    (path / "manifest" / "2024_07.json").write_text("{}")


def test_read_events_counts_once_per_flight(tmp_path):
    cancelled = full_row(Flight_Number_Reporting_Airline="200", Cancelled=1.0, DepDelay=None, ArrDelay=None)
    write_month(tmp_path, rows=[full_row(), cancelled])
    evs = replay.read_events(str(tmp_path), D, D)
    assert [m["event_type"] for _, m in evs] == ["cancelled", "departed", "landed"]  # cancelled at 08:00 first


def test_day_events_reads_only_that_day(tmp_path):
    write_month(tmp_path, rows=[full_row(), full_row(FlightDate=D + ONE_DAY)])
    evs = replay.day_events(str(tmp_path), D + ONE_DAY)
    assert {e.message["flight_date"] for e in evs} == {"2024-07-20"} and len(evs) == 2


def test_resume_wins_over_start(caplog):
    start = replay.effective_start(requested=D, resume=D + 3 * ONE_DAY)
    assert start == D + 4 * ONE_DAY and "resuming" in caplog.text
    assert replay.effective_start(requested=D, resume=None) == D


class Record:
    def __init__(self, offset, key, value):
        self.offset, self.key, self.value = offset, key, value


class FakeConsumer:
    """A topic as lists of (key, value) per partition, read back the way kafka-python does."""

    def __init__(self, logs, first=None):
        self.logs, self.first = logs, first or {}
        self.reads = 0

    def partitions_for_topic(self, topic):
        return set(self.logs)

    def assign(self, tps):
        self.tp = tps[0]

    def beginning_offsets(self, tps):
        return {tp: self.first.get(tp.partition, 0) for tp in tps}

    def end_offsets(self, tps):
        return {tp: len(self.logs[tp.partition]) for tp in tps}

    def seek(self, tp, offset):
        self.pos = offset

    def position(self, tp):
        return self.pos

    def poll(self, timeout_ms=0, max_records=None):
        log = self.logs[self.tp.partition]
        batch = [Record(o, *log[o]) for o in range(self.pos, min(self.pos + 2, len(log)))]
        self.pos += len(batch)
        self.reads += len(batch)
        return {self.tp: batch} if batch else {}


def closed(day, p):
    return b"day_closed", json.dumps(replay_events.day_closed(day, p)).encode()


def test_last_closed_days_reads_back_until_a_close():
    flight = (b"DL1|2024-07-19|ATL", b"{}")
    logs = {
        0: [closed(D, 0), flight, closed(D + ONE_DAY, 0)] + [flight] * 7,
        1: [flight] * 4,
        2: [closed(D, 2)] + [flight] * 3,
    }
    consumer = FakeConsumer(logs, first={2: 1})  # partition 2 lost its close to retention
    assert replay.last_closed_days(consumer, "t", chunk=3) == ({0: D + ONE_DAY, 1: None, 2: None}, False)


def test_last_closed_days_sees_the_end_marker_after_the_last_close():
    flight, end = (b"DL1|2024-07-19|ATL", b"{}"), (b"ZZZ", b"{}")
    ended = FakeConsumer({0: [closed(D, 0), flight, end] + [flight] * 5, 1: [closed(D, 1)]})
    assert replay.last_closed_days(ended, "t", chunk=3) == ({0: D, 1: D}, True)
    earlier = FakeConsumer({0: [end, closed(D, 0)], 1: [closed(D, 1)]})  # a marker from an older run
    assert replay.last_closed_days(earlier, "t", chunk=3) == ({0: D, 1: D}, False)


def test_a_day_is_not_closed_after_a_refused_message():
    fake = FakeProducer(refuse=[2])
    recs = [(delivery(), None, None), (delivery(), None, None)] + [
        (None, replay_events.day_closed(D, p), p) for p in (0, 1, 2)
    ]
    with pytest.raises(RuntimeError, match="did not accept 1 messages"):
        replay.send(fake, "t", recs)
    assert [k for k, _, _ in fake.sent].count("day_closed") == 0


def test_one_event_per_flight_for_verification(tmp_path):
    diverted = full_row(Flight_Number_Reporting_Airline="300", Diverted=1.0, ArrDelay=None)
    cancelled = full_row(Flight_Number_Reporting_Airline="200", Cancelled=1.0, DepDelay=None, ArrDelay=None)
    write_month(tmp_path, rows=[full_row(), cancelled, diverted])
    first = replay.one_per_flight(replay.read_events(str(tmp_path), D, D))
    assert sorted(m["event_type"] for m in first) == ["cancelled", "departed", "departed"]
    assert len({m["flight"]["iata"] for m in first}) == 3


def test_send_flushes_what_it_handed_over_when_stopped():
    class Counting(FakeProducer):
        flushed_after = None

        def flush(self):
            self.flushed_after = len(self.sent)

    def stopped_after_three():
        for i in range(10):
            if i == 3:
                raise SystemExit(143)  # what the SIGTERM handler raises
            yield delivery(), None, None

    fake = Counting()
    with pytest.raises(SystemExit):
        replay.send(fake, "t", stopped_after_three())
    assert fake.flushed_after == 3


def test_sigterm_becomes_system_exit():
    import signal

    previous = signal.getsignal(signal.SIGTERM)
    try:
        replay.exit_on_sigterm()
        with pytest.raises(SystemExit):
            signal.raise_signal(signal.SIGTERM)
    finally:
        signal.signal(signal.SIGTERM, previous)


def test_first_events_reads_day_by_day(tmp_path, monkeypatch):
    write_month(tmp_path, rows=[full_row(), full_row(FlightDate=D + ONE_DAY)])
    monkeypatch.setattr(replay, "read_events", None)  # must not build the whole range at once
    first = replay.first_events(str(tmp_path), D, D + ONE_DAY)
    assert [m["flight_date"] for m in first] == ["2024-07-19", "2024-07-20"]
    assert all(m["event_type"] == "departed" for m in first)


def test_closing_marker_only_after_closed_days_and_past_them():
    assert replay.closing_marker(resume=None, end=D, ended=False) is None  # empty topic: nothing to close
    assert replay.closing_marker(resume=D, end=D, ended=True) is None  # the marker is already there
    # closed up to D+5 but asked to end at D: the marker must still pass the last closed day
    assert replay.closing_marker(resume=D + 5 * ONE_DAY, end=D, ended=False) == dt.datetime(2024, 7, 25, 12)


def test_start_after_end_is_refused():
    with pytest.raises(SystemExit, match="after --end"):
        replay.check_range(D + ONE_DAY, D)
    replay.check_range(D, D)


def test_progress_file_keeps_the_run_and_its_result(tmp_path):
    # An experiment compares what the run sent with what the topic holds, and must be repeatable
    path = str(tmp_path / "replay.json")
    run = {"start": "2026-07-01", "end": "2026-07-03", "seed": 42, "speed": 1440.0}
    report = replay.progress_file(path, flights=2, messages=3, run=run)
    report(3)
    report(3, finished="2026-12-10T12:00:00+00:00", end_offsets={0: 2, 1: 1, 2: 4})
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    assert data == {"flights": 2, "messages": 3, "sent": 3, "run": run,
                    "finished": "2026-12-10T12:00:00+00:00", "end_offsets": {"0": 2, "1": 1, "2": 4}}


def test_end_offsets_per_partition():
    class Consumer:
        def partitions_for_topic(self, topic):
            return {0, 1}

        def end_offsets(self, tps):
            return {tp: 10 * (tp.partition + 1) for tp in tps}

    assert replay.end_offsets(Consumer(), "t") == {0: 10, 1: 20}


def test_optional_dates_accept_an_empty_value():
    # Airflow passes every form field, so an unset date arrives as ""
    assert replay.optional_date("") is None
    assert replay.optional_date("2024-07-15") == dt.date(2024, 7, 15)


def test_key_partitioner_asks_the_producers_own_partitioner_and_serializer():
    # with_closes skips a partition's closed day by key: it must pick the partition the producer picks,
    # so it reads both from the producer's config instead of building its own
    class Producer:
        config = {"key_serializer": lambda k: k.encode("utf-8")[::-1],
                  "partitioner": lambda key, every, available: key[0] % len(every)}

    choose = replay.key_partitioner(Producer(), [0, 1, 2])
    assert [choose(k) for k in ("AA1", "AB2", "AC3")] == [ord("1") % 3, ord("2") % 3, ord("3") % 3]
