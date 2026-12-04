import datetime as dt
import json

from streaming import replay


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
    return [(start + dt.timedelta(minutes=i), {"id": i}) for i in range(n)]


def test_delivery_keeps_event_order_without_faults():
    assert [m["id"] for m in replay.delivery_order(events())] == list(range(200))


def test_late_messages_arrive_after_newer_ones():
    sent = [m["id"] for m in replay.delivery_order(events(), late_fraction=0.1, late_minutes=60)]
    assert sorted(sent) == list(range(200))
    assert sent != list(range(200))
    assert sent == [m["id"] for m in replay.delivery_order(events(), late_fraction=0.1, late_minutes=60)]


def test_duplicates_are_extra_copies():
    sent = [m["id"] for m in replay.delivery_order(events(), duplicate_fraction=0.1)]
    assert len(sent) > 200
    assert set(sent) == set(range(200))


class FakeProducer:
    def send(self, topic, key, value):
        pass

    def flush(self):
        pass


def test_progress_file_follows_the_messages_sent(tmp_path):
    path = str(tmp_path / "stream" / "replay.json")
    messages = [{"departure": {"iata": "ATL"}}] * 12000
    report = replay.progress_file(path, flights=11000, messages=len(messages))
    seen = []

    def watched(sent):
        report(sent)
        with open(path, encoding="utf-8") as f:
            seen.append(json.load(f))

    replay.send(FakeProducer(), "topic", messages, report=watched)
    assert [s["sent"] for s in seen] == [5000, 10000, 12000]
    assert seen[-1] == {"flights": 11000, "messages": 12000, "sent": 12000}


def test_marker_is_far_in_the_future():
    marker = replay.marker(dt.datetime(2024, 7, 19, 23, 0))
    assert marker["departure"]["iata"] == replay.MARKER
    assert marker["departure"]["actual"].startswith("2024-07-21T23:00")
