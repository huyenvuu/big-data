"""streaming/faa_status.py: the poller's messages -> what is in force now, in words."""

import datetime as dt
from pathlib import Path

from aviation_stack import faa_poller
from streaming import faa_status

SAMPLE = (Path(__file__).parent / "fixtures" / "faa_nas_status.xml").read_text(encoding="utf-8")
NOW = dt.datetime(2026, 12, 11, 4, 0, tzinfo=dt.timezone.utc)
DELAY = """<AIRPORT_STATUS_INFORMATION><Update_Time>Wed Dec 16 15:07:23 2026 GMT</Update_Time><Delay_type>
<Name>General Arrival/Departure Delay Info</Name><Arrival_Departure_Delay_List><Delay><ARPT>LGA</ARPT>
<Reason>TM Initiatives:SWAP:WX</Reason><Arrival_Departure Type="Departure"><Min>16 minutes</Min><Max>30 minutes</Max>
<Trend>Increasing</Trend></Arrival_Departure></Delay></Arrival_Departure_Delay_List></Delay_type></AIRPORT_STATUS_INFORMATION>"""


def published(xml, known=frozenset()):
    updated, items = faa_poller.parse_status(xml)
    return [value for _, value in faa_poller.messages(updated, items, polled_at=NOW, known=known)]


def test_closures_for_some_aircraft_are_told_from_real_ones():
    status = faa_status.current(published(SAMPLE))
    airlines = [(r["airport"], r["problem"], r["detail"]) for r in status["items"] if r["airlines"]]
    assert airlines == [("SFO", "Flights held at departure", "average 45 minutes, up to 1 hour and 44 minutes"),
                        ("SNA", "Closed at set hours", "every day 07:30-14:15 UTC")]
    others = [r for r in status["items"] if not r["airlines"]]
    assert {r["airport"] for r in others} == {"FLL", "LAX", "HNL", "EWR", "SAN", "LAS"}
    assert {r["problem"] for r in others} == {"Closed to some aircraft"}


def test_only_the_newest_snapshot_counts():
    before, after = published(SAMPLE), published(DELAY)
    status = faa_status.current(before + after)
    assert status["update_time"] == "2026-12-16T15:07:23+00:00"
    assert [(r["airport"], r["problem"], r["detail"], r["reason"]) for r in status["items"]] == [
        ("LGA", "Departure delays", "16 minutes to 30 minutes, increasing", "weather")]


def test_an_item_kafka_no_longer_holds_is_counted():
    messages = published(SAMPLE)
    status = faa_status.current(messages[1:])  # the oldest message is gone
    assert status["missing"] == 1
    assert faa_status.current([]) is None
