"""aviation_stack/faa_poller.py: FAA NAS Status XML -> one Kafka message per reported item."""
import datetime as dt
import json
from pathlib import Path

import pytest

from aviation_stack import faa_poller

SAMPLE = (Path(__file__).parent / "fixtures" / "faa_nas_status.xml").read_text(encoding="utf-8")
UPDATED = dt.datetime(2026, 12, 11, 3, 53, 17, tzinfo=dt.timezone.utc)
NOW = dt.datetime(2026, 12, 11, 3, 55, tzinfo=dt.timezone.utc)

# Not an FAA file: a made-up status with a nested element, an attribute and a list type the
# real sample does not have, to check that unknown shapes are kept instead of crashing the poller
UNKNOWN_SHAPE = """<AIRPORT_STATUS_INFORMATION><Update_Time>Fri Dec 11 04:10:00 2026 GMT</Update_Time>
<Delay_type><Name>Something New</Name><New_List><Item><ARPT>ORD</ARPT>
<Detail kind="x"><Min>15</Min></Detail></Item><Item><Center>ZNY</Center></Item></New_List></Delay_type>
</AIRPORT_STATUS_INFORMATION>"""


def test_update_time_is_utc():
    assert faa_poller.parse_update_time("Fri Dec 11 03:53:17 2026 GMT") == UPDATED


def test_every_item_of_the_sample_is_one_entry():
    updated, items = faa_poller.parse_status(SAMPLE)
    assert updated == UPDATED
    assert len(items) == 9  # 1 ground delay program + 8 airport closures
    gdp = items[0]
    assert gdp["category"] == "Ground Delay Programs"
    assert gdp["airport"] == "SFO"
    assert gdp["fields"] == {"ARPT": "SFO", "Reason": "low ceilings", "Avg": "45 minutes",
                             "Max": "1 hour and 44 minutes"}
    assert gdp["raw_xml"].startswith("<Ground_Delay>") and "low ceilings" in gdp["raw_xml"]
    assert [i["airport"] for i in items if i["category"] == "Airport Closures"][:2] == ["SNA", "FLL"]


def test_unknown_shapes_are_kept_flat():
    _, items = faa_poller.parse_status(UNKNOWN_SHAPE)
    assert items[0]["fields"] == {"ARPT": "ORD", "Detail@kind": "x", "Detail.Min": "15"}
    assert items[1]["airport"] is None and items[1]["fields"] == {"Center": "ZNY"}


def test_a_status_with_nothing_reported_has_no_items():
    xml = "<AIRPORT_STATUS_INFORMATION><Update_Time>Fri Dec 11 05:00:00 2026 GMT</Update_Time></AIRPORT_STATUS_INFORMATION>"
    assert faa_poller.parse_status(xml)[1] == []


def test_not_the_expected_document_is_an_error():
    with pytest.raises(ValueError):
        faa_poller.parse_status("<!doctype html><html><body>maintenance</body></html>")
    with pytest.raises(ValueError):
        faa_poller.parse_status("<AIRPORT_STATUS_INFORMATION></AIRPORT_STATUS_INFORMATION>")  # no Update_Time


def test_messages_are_the_new_items_then_a_snapshot_of_all():
    updated, items = faa_poller.parse_status(SAMPLE)
    out = faa_poller.messages(updated, items, polled_at=NOW, known=frozenset())
    keys = [k for k, _ in out]
    assert keys[0] == "SFO" and keys[-1] == faa_poller.SNAPSHOT and len(out) == 10
    ids = [v["event_id"] for _, v in out[:-1]]
    assert len(set(ids)) == 9
    snapshot = out[-1][1]
    assert snapshot == {"source": "faa_nas_status", "event_type": "snapshot", "update_time": "2026-12-11T03:53:17+00:00",
                        "polled_at": "2026-12-11T03:55:00+00:00", "items": 9, "new": 9, "ids": sorted(ids),
                        "event_id": "2026-12-11T03:53:17+00:00|snapshot"}
    json.dumps(out)  # serialisable


def test_an_item_keeps_its_id_across_updates_and_is_sent_once():
    # the FAA moves Update_Time every few minutes with the same items (seen on 2026-12-11)
    updated, items = faa_poller.parse_status(SAMPLE)
    first = faa_poller.messages(updated, items, polled_at=NOW, known=frozenset())
    known = frozenset(first[-1][1]["ids"])
    later = faa_poller.messages(updated + dt.timedelta(minutes=5), items, polled_at=NOW, known=known)
    assert [k for k, _ in later] == [faa_poller.SNAPSHOT]
    assert later[0][1]["ids"] == first[-1][1]["ids"] and later[0][1]["new"] == 0


class FakeProducer:
    """Refuses every message (fail=True) or the messages with a key in `refuse`."""

    def __init__(self, fail=False, refuse=()):
        self.sent, self.fail, self.refuse = [], fail, set(refuse)

    def send(self, topic, key, value):
        self.sent.append((topic, key, value))
        self.key = key
        return self

    def refused(self):
        return self.fail or self.key in self.refuse

    def add_callback(self, callback):
        if not self.refused():
            callback("metadata")
        return self

    def add_errback(self, errback):
        if self.refused():
            errback(RuntimeError("broker down"))
        return self

    def flush(self):
        pass


def fake_get(text, status=200):
    class Response:
        status_code = status

    Response.text = text
    return lambda url, timeout: Response()


def test_poll_publishes_only_a_new_update_time():
    producer = FakeProducer()
    state = faa_poller.poll_once(fake_get(SAMPLE), producer, "aviation.faa", state=None, now=NOW)
    assert state.update_time == UPDATED and len(state.ids) == 9 and len(producer.sent) == 10
    again = faa_poller.poll_once(fake_get(SAMPLE), producer, "aviation.faa", state=state, now=NOW)
    assert again == state and len(producer.sent) == 10


def test_same_items_under_a_new_update_time_send_only_a_snapshot():
    producer = FakeProducer()
    state = faa_poller.poll_once(fake_get(SAMPLE), producer, "aviation.faa", state=None, now=NOW)
    newer = SAMPLE.replace("Fri Dec 11 03:53:17 2026 GMT", "Fri Dec 11 03:57:53 2026 GMT")
    state = faa_poller.poll_once(fake_get(newer), producer, "aviation.faa", state=state, now=NOW)
    assert state.update_time == dt.datetime(2026, 12, 11, 3, 57, 53, tzinfo=dt.timezone.utc)
    assert [k for _, k, _ in producer.sent[10:]] == [faa_poller.SNAPSHOT]


def test_a_bad_answer_keeps_the_last_state():
    producer = FakeProducer()
    state = faa_poller.State(UPDATED, frozenset())
    for get in (fake_get("", status=503), fake_get("<html>oops</html>")):
        assert faa_poller.poll_once(get, producer, "aviation.faa", state=state, now=NOW) == state
    assert producer.sent == []


def test_a_kafka_refusal_does_not_advance_so_the_next_poll_sends_again():
    state = faa_poller.poll_once(fake_get(SAMPLE), FakeProducer(fail=True), "aviation.faa", state=None, now=NOW)
    assert state is None


def test_a_refused_item_holds_back_the_snapshot():
    # a snapshot that lists an item Kafka refused would make a restarted poller skip that item for good
    producer = FakeProducer(refuse={"SFO"})
    state = faa_poller.poll_once(fake_get(SAMPLE), producer, "aviation.faa", state=None, now=NOW)
    assert len(state.ids) == 8  # the 8 stored items, not the refused one
    assert faa_poller.SNAPSHOT not in [k for _, k, _ in producer.sent]


def test_items_stored_before_a_refused_snapshot_keep_their_ids_at_the_next_update():
    # the snapshot is refused but every item is in the topic: the next poll comes under a newer
    # Update_Time, and must not send those items again under new ids
    producer = FakeProducer(refuse={faa_poller.SNAPSHOT})
    state = faa_poller.poll_once(fake_get(SAMPLE), producer, "aviation.faa", state=None, now=NOW)
    first = [v["event_id"] for _, k, v in producer.sent if k != faa_poller.SNAPSHOT]
    assert len(first) == 9 and state.ids == frozenset(first)
    newer = SAMPLE.replace("Fri Dec 11 03:53:17 2026 GMT", "Fri Dec 11 03:57:53 2026 GMT")
    producer.refuse = set()
    producer.sent = []
    state = faa_poller.poll_once(fake_get(newer), producer, "aviation.faa", state=state, now=NOW)
    assert [k for _, k, _ in producer.sent] == [faa_poller.SNAPSHOT]
    assert sorted(producer.sent[0][2]["ids"]) == sorted(first) and state.ids == frozenset(first)


def test_after_a_refused_item_only_that_item_goes_again():
    producer = FakeProducer(refuse={"SFO"})
    state = faa_poller.poll_once(fake_get(SAMPLE), producer, "aviation.faa", state=None, now=NOW)
    stored = {v["event_id"] for _, k, v in producer.sent if k not in ("SFO", faa_poller.SNAPSHOT)}
    assert state.ids == frozenset(stored)
    producer.refuse, producer.sent = set(), []
    state = faa_poller.poll_once(fake_get(SAMPLE), producer, "aviation.faa", state=state, now=NOW)
    assert [k for _, k, _ in producer.sent] == ["SFO", faa_poller.SNAPSHOT]
    assert state.update_time == UPDATED


def test_last_state_refuses_a_range_it_could_not_read():
    class Silent(FakeConsumer):
        def poll(self, timeout_ms=0):
            return {}

    with pytest.raises(RuntimeError, match="could not be read"):
        faa_poller.last_state(Silent([{"event_type": "faa_status", "event_id": "x"}]), "aviation.faa")


def test_an_older_update_time_is_ignored():
    later = faa_poller.State(UPDATED + dt.timedelta(minutes=5), frozenset())
    producer = FakeProducer()
    assert faa_poller.poll_once(fake_get(SAMPLE), producer, "aviation.faa", state=later, now=NOW) == later
    assert producer.sent == []


def test_the_state_comes_back_from_the_last_snapshot():
    updated, items = faa_poller.parse_status(SAMPLE)
    snapshot = faa_poller.messages(updated, items, polled_at=NOW, known=frozenset())[-1][1]
    assert faa_poller.state_of(snapshot) == faa_poller.State(UPDATED, frozenset(snapshot["ids"]))
    assert faa_poller.state_of({"event_type": "faa_status"}) is None  # a run cut before its snapshot
    # a snapshot of the first version, without ids: start over instead of failing
    assert faa_poller.state_of({"event_type": "snapshot", "update_time": "2026-12-11T03:53:17+00:00"}) is None


def test_entity_tricks_are_refused():
    bomb = ('<?xml version="1.0"?><!DOCTYPE x [<!ENTITY a "aaaaaaaaaa"><!ENTITY b "&a;&a;&a;&a;&a;">]>'
            "<AIRPORT_STATUS_INFORMATION><Update_Time>&b;</Update_Time></AIRPORT_STATUS_INFORMATION>")
    with pytest.raises(ValueError):
        faa_poller.parse_status(bomb)


def test_an_item_that_ends_and_comes_back_gets_a_new_id():
    # same content again later (e.g. a second ground stop with the same text): downstream dedupe on
    # event_id must not drop the second occurrence
    updated, items = faa_poller.parse_status(SAMPLE)
    first = faa_poller.messages(updated, items, polled_at=NOW, known=frozenset())
    gone = faa_poller.messages(updated + dt.timedelta(minutes=5), items[1:], polled_at=NOW,
                               known=frozenset(first[-1][1]["ids"]))
    back = faa_poller.messages(updated + dt.timedelta(minutes=10), items, polled_at=NOW,
                               known=frozenset(gone[-1][1]["ids"]))
    assert [k for k, _ in back] == ["SFO", faa_poller.SNAPSHOT]
    assert back[0][1]["event_id"] != first[0][1]["event_id"]
    assert back[0][1]["event_id"].endswith("@" + (updated + dt.timedelta(minutes=10)).isoformat())


def test_ids_of_the_first_version_still_match():
    # snapshots written before ids had a time part: the bare digest
    updated, items = faa_poller.parse_status(SAMPLE)
    first = faa_poller.messages(updated, items, polled_at=NOW, known=frozenset())
    bare = frozenset(i.split("@")[0] for i in first[-1][1]["ids"])
    later = faa_poller.messages(updated + dt.timedelta(minutes=5), items, polled_at=NOW, known=bare)
    assert [k for k, _ in later] == [faa_poller.SNAPSHOT]


class Record:
    def __init__(self, offset, value):
        self.offset, self.value = offset, json.dumps(value).encode()


class FakeConsumer:
    """One partition, read back the way kafka-python does, two records per poll."""

    def __init__(self, values):
        self.values = values

    def partitions_for_topic(self, topic):
        return {0}

    def assign(self, tps):
        self.tp = tps[0]

    def beginning_offsets(self, tps):
        return {tp: 0 for tp in tps}

    def end_offsets(self, tps):
        return {tp: len(self.values) for tp in tps}

    def seek(self, tp, offset):
        self.pos = offset

    def position(self, tp):
        return self.pos

    def poll(self, timeout_ms=0):
        batch = [Record(o, self.values[o]) for o in range(self.pos, min(self.pos + 2, len(self.values)))]
        self.pos += len(batch)
        return {self.tp: batch} if batch else {}


def test_the_state_after_a_crash_between_items_and_snapshot_knows_those_items():
    updated, items = faa_poller.parse_status(SAMPLE)
    first = faa_poller.messages(updated, items[:3], polled_at=NOW, known=frozenset())
    later = faa_poller.messages(updated + dt.timedelta(minutes=5), items, polled_at=NOW,
                                known=frozenset(first[-1][1]["ids"]))
    # the second update's items went out, its snapshot did not
    log = [v for _, v in first] + [v for _, v in later[:-1]]
    state = faa_poller.last_state(FakeConsumer(log), "aviation.faa", chunk=3)
    assert state.update_time == UPDATED
    assert state.ids == frozenset(first[-1][1]["ids"]) | {v["event_id"] for _, v in later[:-1]}
    # so the next update sends only its snapshot
    again = faa_poller.messages(updated + dt.timedelta(minutes=10), items, polled_at=NOW, known=state.ids)
    assert [k for k, _ in again] == [faa_poller.SNAPSHOT]


def test_no_snapshot_in_the_topic_is_no_state():
    assert faa_poller.last_state(FakeConsumer([]), "aviation.faa") is None


def test_items_of_the_first_update_without_its_snapshot_keep_their_ids_after_a_restart():
    # the first update ever was cut before its snapshot: a restart must not send those items again
    # under the next Update_Time's ids (the same as kept() does while the poller runs)
    state = faa_poller.last_state(FakeConsumer([{"event_type": "faa_status", "event_id": "x@t"}]), "aviation.faa")
    assert state.ids == frozenset({"x@t"}) and state.update_time.year == 1


class TimingOutProducer(FakeProducer):
    def send(self, topic, key, value):
        raise TimeoutError("KafkaTimeoutError: Failed to update metadata after 60.0 secs")


def test_kafka_out_of_reach_keeps_the_poller_alive():
    # kafka-python raises from send() when it cannot reach any broker: retry next poll, no crash
    state = faa_poller.poll_once(fake_get(SAMPLE), TimingOutProducer(), "aviation.faa", state=None, now=NOW)
    assert state is None
