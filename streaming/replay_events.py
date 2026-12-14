"""The events of one BTS flight on the replay topic (model C).

A flight that left gives two messages: `departed` when it took off, with only what was known at
that moment, and a final one (`landed` or `diverted`) with the whole BTS row in `bts`. A
cancelled flight gives one final message at its scheduled time. The messages keep the
AviationStack shape, so aviation_stack/flight_schema.py reads them as before.

Times are labels of the local clock: departures on the departure airport's clock, arrivals on
the arrival airport's, both written as +00:00 like AviationStack does.
"""

import datetime as dt
from typing import NamedTuple


DEPARTED, LANDED, DIVERTED, CANCELLED, DAY_CLOSED = "departed", "landed", "diverted", "cancelled", "day_closed"
# A final event is never sent before, or with, the departure of its own flight
CLAMP = dt.timedelta(minutes=1)


def clock(day, hhmm):
    """BTS writes times as HHMM integers; 2400 means midnight at the end of the day."""
    return dt.datetime.combine(day, dt.time()) + dt.timedelta(hours=hhmm // 100, minutes=hhmm % 100)


def stamp(moment):
    return moment.strftime("%Y-%m-%dT%H:%M:%S+00:00") if moment else None


class Event(NamedTuple):
    at: dt.datetime  # when it is sent, on the label clock
    key: str  # Kafka key: both events of a flight share it, so they keep their order
    message: dict


def flight_key(row):
    number = str(row["Flight_Number_Reporting_Airline"])
    return f"{row['Reporting_Airline']}{number}|{row['FlightDate'].isoformat()}|{row['Origin']}"


def arrival_label(day, dep_hhmm, arr_hhmm, elapsed_minutes):
    """The scheduled arrival on the arrival airport's clock, on the right day.

    BTS gives only HHMM. The day is the one (before, same, after) that puts the arrival closest
    to departure + scheduled flight time; "earlier than the departure means next day" is wrong
    for short hops westward across a time zone.
    """
    expected = clock(day, dep_hhmm) + dt.timedelta(minutes=elapsed_minutes or 0)
    same_day = clock(day, arr_hhmm)
    candidates = [same_day + dt.timedelta(days=k) for k in (-1, 0, 1)]
    return min(candidates, key=lambda c: abs((c - expected).total_seconds()))


def bts_row(row):
    """The row as JSON values: dates as ISO strings, numbers and nulls unchanged."""
    return {name: value.isoformat() if isinstance(value, dt.date) else value for name, value in row.items()}


def day_closed(day, partition):
    """Sent to one partition once every message of `day` is in it. Has no `departure` on purpose."""
    return {"event_type": DAY_CLOSED, "day": day.isoformat(), "partition": partition}


def lifecycle(row):
    """The events of one flight, and whether its final event had to be moved after the departure."""
    day = row["FlightDate"]
    scheduled = clock(day, row["CRSDepTime"])
    delay = row["DepDelay"]
    airline, number = row["Reporting_Airline"], str(row["Flight_Number_Reporting_Airline"])
    key = flight_key(row)
    arrival = None
    if row["CRSArrTime"] is not None:
        arrival = arrival_label(day, row["CRSDepTime"], row["CRSArrTime"], row["CRSElapsedTime"])

    def message(event, status, actual=None, arrived=None, arrival_delay=None, final=True):
        body = {
            "event_type": event,
            "event_id": f"{key}|{row['CRSDepTime']}|{event}",
            "flight_date": day.isoformat(),
            "flight_status": status,
            "departure": {
                "iata": row["Origin"],
                "scheduled": stamp(scheduled),
                "actual": stamp(actual),
                "delay": int(delay) if actual else None,
            },
            "arrival": {
                "iata": row["Dest"],
                "scheduled": stamp(arrival),
                "actual": stamp(arrived),
                "delay": arrival_delay,
            },
            "airline": {"iata": airline},
            "flight": {"number": number, "iata": airline + number, "codeshared": None},
        }
        # The aircraft is known before departure; ml.same_day follows it from one flight to the next
        if row.get("Tail_Number"):
            body["aircraft"] = {"registration": row["Tail_Number"]}
        if final:
            body["bts"] = bts_row(row)
        return body

    if row["Cancelled"] == 1:
        return [Event(scheduled, key, message(CANCELLED, "cancelled"))], False
    if delay is None:  # flew, but BTS has no departure time: its real status, at the schedule
        event = DIVERTED if row["Diverted"] == 1 else LANDED
        return [Event(scheduled, key, message(event, event))], False

    took_off = scheduled + dt.timedelta(minutes=delay)
    departed = Event(took_off, key, message(DEPARTED, "active", took_off, final=False))
    base = arrival or took_off
    if row["Diverted"] == 1:
        at = base + dt.timedelta(minutes=delay)
        final = message(DIVERTED, "diverted", took_off)
    else:
        arrival_delay = None if row["ArrDelay"] is None else int(row["ArrDelay"])
        at = base + dt.timedelta(minutes=arrival_delay or 0)
        final = message(LANDED, "landed", took_off, at, arrival_delay)
    clamped = at < took_off + CLAMP
    if clamped:
        at = took_off + CLAMP
    return [departed, Event(at, key, final)], clamped
