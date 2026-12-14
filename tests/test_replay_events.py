import datetime as dt

from batch.ingest_history import SCHEMA
from streaming import replay_events

D = dt.date(2024, 7, 19)


def row(**changes):
    """One BTS row with all 28 columns of the master dataset."""
    base = {
        "Year": 2024, "Month": 7, "DayofMonth": 19, "DayOfWeek": 5, "FlightDate": D,
        "Reporting_Airline": "DL", "Tail_Number": "N123DL", "Flight_Number_Reporting_Airline": "100",
        "Origin": "ATL", "OriginState": "GA", "Dest": "JFK", "DestState": "NY",
        "CRSDepTime": 800, "DepDelay": 20.0, "DepDel15": 1.0, "CRSArrTime": 1015, "ArrDelay": 12.0, "ArrDel15": 0.0,
        "Cancelled": 0.0, "CancellationCode": None, "Diverted": 0.0, "CRSElapsedTime": 135.0, "Distance": 760.0,
        "CarrierDelay": None, "WeatherDelay": None, "NASDelay": None, "SecurityDelay": None, "LateAircraftDelay": None,
    }
    return {**base, **changes}


def test_departed_then_landed():
    (dep, fin), clamped = replay_events.lifecycle(row())
    assert not clamped
    assert dep.at == dt.datetime(2024, 7, 19, 8, 20) and fin.at == dt.datetime(2024, 7, 19, 10, 27)
    assert dep.key == fin.key == "DL100|2024-07-19|ATL"
    assert dep.message["event_type"] == "departed" and dep.message["flight_status"] == "active"
    assert dep.message["arrival"]["delay"] is None and "bts" not in dep.message
    assert dep.message["event_id"] == "DL100|2024-07-19|ATL|800|departed"
    assert fin.message["flight_status"] == "landed" and fin.message["arrival"]["delay"] == 12
    assert fin.message["arrival"]["actual"] == "2024-07-19T10:27:00+00:00"
    assert set(fin.message["bts"]) == set(SCHEMA.names) and fin.message["bts"]["FlightDate"] == "2024-07-19"


def test_cancelled_is_one_final_event_at_schedule():
    (only,), _ = replay_events.lifecycle(row(Cancelled=1.0, DepDelay=None, ArrDelay=None, CancellationCode="B"))
    assert only.at == dt.datetime(2024, 7, 19, 8, 0) and only.message["flight_status"] == "cancelled"
    assert only.message["departure"]["actual"] is None and only.message["bts"]["CancellationCode"] == "B"


def test_diverted_final_has_no_arrival_delay():
    (_, fin), _ = replay_events.lifecycle(row(Diverted=1.0, ArrDelay=None))
    assert fin.message["flight_status"] == "diverted" and fin.message["arrival"]["delay"] is None
    assert fin.at == dt.datetime(2024, 7, 19, 10, 35)  # CRSArr 10:15 + DepDelay 20


def test_arrival_day_from_elapsed_overnight():
    assert replay_events.arrival_label(D, 2330, 130, 120.0) == dt.datetime(2024, 7, 20, 1, 30)


def test_arrival_day_from_elapsed_short_westbound_hop():
    # ATL 10:00 -> BHM 09:55 local, 55 min: same day, not the next
    assert replay_events.arrival_label(D, 1000, 955, 55.0) == dt.datetime(2024, 7, 19, 9, 55)


def test_final_is_clamped_after_departed():
    (dep, fin), clamped = replay_events.lifecycle(
        row(CRSDepTime=1000, DepDelay=10.0, CRSArrTime=955, CRSElapsedTime=55.0, ArrDelay=-5.0)
    )
    assert clamped and fin.at == dep.at + replay_events.CLAMP


def test_midnight_2400_departure():
    (dep, _), _ = replay_events.lifecycle(row(CRSDepTime=2400, DepDelay=0.0, CRSArrTime=215, CRSElapsedTime=135.0))
    assert dep.at == dt.datetime(2024, 7, 20, 0, 0)


def test_day_closed_has_no_departure():
    m = replay_events.day_closed(D, 2)
    assert m == {"event_type": "day_closed", "day": "2024-07-19", "partition": 2}


def test_no_departure_delay_but_not_cancelled_keeps_its_status():
    # the stream must not count it as a cancellation the batch layer does not have
    (only,), _ = replay_events.lifecycle(row(DepDelay=None))
    assert only.message["event_type"] == "landed" and only.message["flight_status"] == "landed"
    assert only.message["departure"]["actual"] is None and only.at == dt.datetime(2024, 7, 19, 8, 0)
    assert only.message["bts"]["Cancelled"] == 0.0
