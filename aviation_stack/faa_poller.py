"""FAA NAS Status -> Kafka (aviation.faa): what the FAA reports right now, one message per item.

    python -m aviation_stack.faa_poller --bootstrap kafka:9092            # every 300 s, until stopped
    python -m aviation_stack.faa_poller --bootstrap kafka:9092 --once     # one request

The FAA serves only the current status (no history), as XML, with no key. Its Update_Time moves every
few minutes even when nothing changed (seen 2026-12-11: four updates in 15 minutes, the same 9 items),
so a new Update_Time alone is no news. Each poll with a new Update_Time publishes:
- one message per item not published before (a ground delay program, an airport closure, a ground
  stop, ...), keyed by airport, with the item's own XML in raw_xml. Its event_id is a digest of its
  content, so an item that stays in force keeps its id and goes out once;
- one `snapshot` message: the ids of every item in force, so a reader knows the current set (an item
  missing from it has ended) and can tell "nothing reported" from "no poller".
Items are read by structure (Delay_type -> Name, *_List -> items), not by tag name, because the
published DTD is gone: a kind of item never seen before is kept and logged, never a crash.

Delivery is at-least-once: after a restart the poller takes its state back from the last snapshot in
the topic; a message repeated by a crash between an item and its snapshot has the same event_id.
"""
import argparse
import collections
import datetime as dt
import hashlib
import json
import logging
import os
import signal
import time
import xml.etree.ElementTree as ET

from defusedxml import ElementTree as SafeET  # refuses entity tricks (billion laughs, external entities)

logger = logging.getLogger("faa_poller")

URL = "https://nasstatus.faa.gov/api/airport-status-information"
SOURCE = "faa_nas_status"
SNAPSHOT = "SNAPSHOT"  # key of the per-update summary message
State = collections.namedtuple("State", "update_time ids")  # what the last snapshot said
SEEN_CATEGORIES = {"Ground Delay Programs", "Airport Closures"}  # in tests/fixtures/faa_nas_status.xml


def parse_update_time(text):
    """'Fri Dec 11 03:53:17 2026 GMT' -> aware UTC datetime."""
    return dt.datetime.strptime(text.strip(), "%a %b %d %H:%M:%S %Y GMT").replace(tzinfo=dt.timezone.utc)


def flatten(element, prefix=""):
    """Leaf texts and attributes of an element, keyed by their path below it."""
    fields = {}

    def put(key, value):
        fields[key] = f"{fields[key]}; {value}" if key in fields else value

    for child in element:
        path = f"{prefix}{child.tag}"
        for name, value in child.attrib.items():
            put(f"{path}@{name}", value)
        if len(child):
            for key, value in flatten(child, f"{path}.").items():
                put(key, value)
        elif (child.text or "").strip():
            put(path, child.text.strip())
    return fields


def parse_status(text):
    """(Update_Time, items); each item: category, airport (None if the item names none), fields, raw_xml."""
    try:
        root = SafeET.fromstring(text, forbid_dtd=True)
    except (ET.ParseError, ValueError) as e:  # defusedxml's refusals are ValueErrors too
        raise ValueError(f"not an FAA status document: {e}") from None
    if root.tag != "AIRPORT_STATUS_INFORMATION" or root.find("Update_Time") is None:
        raise ValueError(f"unexpected document: <{root.tag}> without Update_Time")
    updated = parse_update_time(root.findtext("Update_Time"))
    items = []
    for delay_type in root.findall("Delay_type"):
        category = (delay_type.findtext("Name") or "unknown").strip()
        if category not in SEEN_CATEGORIES:
            logger.info("FAA category not seen before: %s", category)
        for listing in delay_type:
            if listing.tag == "Name":
                continue
            for item in listing:
                fields = flatten(item)
                items.append({"category": category, "airport": fields.get("ARPT"), "fields": fields,
                              "raw_xml": ET.tostring(item, encoding="unicode").strip()})
    return updated, items


def messages(updated, items, polled_at, known):
    """(key, value) pairs for one Update_Time: the items whose id is not in `known`, then the snapshot."""
    when = updated.isoformat()
    out, seen, ids = [], {}, []
    for item in items:
        digest = hashlib.sha1(f"{item['category']}|{item['raw_xml']}".encode()).hexdigest()[:16]
        seen[digest] = seen.get(digest, 0) + 1
        event_id = digest + (f"#{seen[digest]}" if seen[digest] > 1 else "")
        ids.append(event_id)
        if event_id in known:
            continue
        value = {"source": SOURCE, "event_type": "faa_status", "update_time": when,
                 "polled_at": polled_at.isoformat(), **item, "event_id": event_id}
        out.append((item["airport"] or item["category"], value))
    out.append((SNAPSHOT, {"source": SOURCE, "event_type": "snapshot", "update_time": when,
                           "polled_at": polled_at.isoformat(), "items": len(ids), "new": len(out),
                           "ids": sorted(ids), "event_id": f"{when}|snapshot"}))
    return out


def state_of(value):
    """The State a snapshot message records; None for any other message."""
    if value.get("event_type") != "snapshot" or "ids" not in value:
        return None
    return State(dt.datetime.fromisoformat(value["update_time"]), frozenset(value["ids"]))


def poll_once(get, producer, topic, state, now):
    """One request. Returns the State now published: `state` unless a new one went out whole."""
    try:
        response = get(URL, timeout=30)
    except Exception as e:  # network: try again at the next poll
        logger.warning("FAA request failed: %s", type(e).__name__)
        return state
    if response.status_code != 200:
        logger.warning("FAA answered HTTP %s", response.status_code)
        return state
    try:
        updated, items = parse_status(response.text)
    except ValueError as e:
        logger.warning("FAA answer skipped: %s", e)
        return state
    if state is not None and updated <= state.update_time:  # the same status, or an older copy of it
        return state
    out = messages(updated, items, now, state.ids if state else frozenset())
    # The items first and the snapshot only once they are all written: a restarted poller trusts the
    # snapshot's ids, so a snapshot listing a refused item would hide that item for good. A crash
    # between the two only sends the items again, under the same event_id.
    for batch in (out[:-1], out[-1:]):
        refused = []
        for key, value in batch:
            producer.send(topic, key=key, value=value).add_errback(refused.append)
        producer.flush()
        if refused:
            logger.error("Kafka refused %d message(s) for %s; sending them again next poll", len(refused), updated)
            return state
    snapshot = out[-1][1]
    logger.info("FAA status of %s: %d item(s) in force, %d new", snapshot["update_time"], snapshot["items"], snapshot["new"])
    return state_of(snapshot)


def last_state(consumer, topic):
    """The State of the newest snapshot at the end of the topic, or None (then everything goes again)."""
    from kafka import TopicPartition

    newest = None
    for p in sorted(consumer.partitions_for_topic(topic) or ()):
        tp = TopicPartition(topic, p)
        consumer.assign([tp])
        first, end = consumer.beginning_offsets([tp])[tp], consumer.end_offsets([tp])[tp]
        if end <= first:
            continue
        consumer.seek(tp, end - 1)
        for _ in range(10):
            records = consumer.poll(timeout_ms=1000).get(tp, [])
            if records:
                state = state_of(json.loads(records[-1].value))
                if state and (newest is None or state.update_time > newest.update_time):
                    newest = state
                break
    return newest


def main(argv=None):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default="aviation.faa")
    parser.add_argument("--interval", type=int, default=300, help="Seconds between requests")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args(argv)

    import requests
    from kafka import KafkaConsumer, KafkaProducer

    def stop(*_):  # `kubectl delete` sends SIGTERM: leave through the finally below, which flushes
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, stop)
    servers = args.bootstrap.split(",")
    consumer = KafkaConsumer(bootstrap_servers=servers, group_id=None, enable_auto_commit=False)
    try:
        state = last_state(consumer, args.topic)
    finally:
        consumer.close()
    logger.info("last snapshot in %s: %s", args.topic,
                f"{state.update_time.isoformat()}, {len(state.ids)} item(s)" if state else None)
    producer = KafkaProducer(bootstrap_servers=servers, acks="all", enable_idempotence=True,
                             key_serializer=lambda k: k.encode("utf-8"),
                             value_serializer=lambda v: json.dumps(v).encode("utf-8"))
    session = requests.Session()
    session.headers["User-Agent"] = "aero-capstone-faa-poller/1.0"
    try:
        while True:
            state = poll_once(session.get, producer, args.topic, state, dt.datetime.now(dt.timezone.utc))
            if args.once:
                return
            time.sleep(args.interval)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
