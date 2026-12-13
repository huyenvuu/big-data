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

    def add_errback(self, errback):
        if self.fail or self.key in self.refuse:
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
    assert state is None
    assert faa_poller.SNAPSHOT not in [k for _, k, _ in producer.sent]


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
