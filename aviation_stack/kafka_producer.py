"""AviationStack flights -> Kafka, within the free plan of 100 requests a month.

    python -m aviation_stack.kafka_producer --once      one request, then exit (Airflow aero_api_poll)
    python -m aviation_stack.kafka_producer             one request every AVIATIONSTACK_POLL_SECONDS

The airline of a request follows a fixed rotation over 8-hour slots, so three runs a day cover
the list in turn and a retried run asks for the same airline. Each flight is sent unchanged, plus
`polled_at` and `poll_id`, keyed by `flight.iata|flight_date`.

Exit codes: 0 sent (possibly no flights), 1 failed, 3 quota used up (usage_limit_reached or
HTTP 429: never retried, every request counts), 4 the plan refuses HTTPS. The key is never sent
over plain HTTP unless --scheme http is given, and never written to the log.
"""
import argparse
import datetime as dt
import json
import logging
import os
import time

logger = logging.getLogger(__name__)

OK, FAILED, QUOTA, HTTPS_REFUSED = 0, 1, 3, 4
SLOT = dt.timedelta(hours=8)
HOST_PATH = "api.aviationstack.com/v1/flights"
# US carriers only, so the quota is spent on flights in scope; the stream drops their international routes
AIRLINES = "AA,DL,UA,WN,B6,AS,NK,F9,HA,G4"


def airline_for(now, airlines):
    """The airline of the 8-hour slot that contains `now`."""
    slot = int(now.timestamp()) // int(SLOT.total_seconds())
    return airlines[slot % len(airlines)]


def message_key(flight):
    """`flight.iata|flight_date`, or airline + number when the flight has no IATA code."""
    number = flight.get("flight") or {}
    code = number.get("iata") or (
        ((flight.get("airline") or {}).get("iata") or "") + (number.get("number") or "")
    )
    return f"{code}|{flight.get('flight_date')}" if code else None


def _error_code(body):
    error = body.get("error") if isinstance(body, dict) else None
    return error.get("code") if isinstance(error, dict) else None


def poll_once(get, producer, topic, api_key, airline, scheme, now):
    """One request and its flights to Kafka. Returns an exit code."""
    try:
        response = get(f"{scheme}://{HOST_PATH}", params={"access_key": api_key, "airline_iata": airline}, timeout=30)
        body = response.json()
    except Exception as e:  # requests puts the URL, with the key, in its messages
        logger.error("Request for %s failed: %s", airline, type(e).__name__)
        return FAILED
    code = _error_code(body)
    if response.status_code == 429 or code == "usage_limit_reached":
        logger.error("AviationStack quota used up (%s): not retrying", code or "HTTP 429")
        return QUOTA
    if code == "https_access_restricted":
        logger.error("The AviationStack plan refuses HTTPS. Use --scheme http to send the key in clear text")
        return HTTPS_REFUSED
    if response.status_code != 200 or code or not isinstance(body.get("data"), list):
        logger.error("AviationStack answered HTTP %s, error %s", response.status_code, code)
        return FAILED

    polled_at = now.astimezone(dt.timezone.utc)
    extra = {"polled_at": polled_at.isoformat(timespec="seconds"),
             "poll_id": f"{polled_at:%Y%m%dT%H%M%SZ}-{airline}"}
    refused = []
    for flight in body["data"]:
        producer.send(topic, key=message_key(flight), value={**flight, **extra}).add_errback(refused.append)
    producer.flush()
    if refused:
        logger.error("Kafka did not accept %d of %d flights", len(refused), len(body["data"]))
        return FAILED
    logger.info("Sent %d flights of %s to %s (%s)", len(body["data"]), airline, topic, extra["poll_id"])
    return OK


def kafka_producer(bootstrap):
    from kafka import KafkaProducer  # kafka-python

    return KafkaProducer(
        bootstrap_servers=bootstrap.split(","),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        enable_idempotence=True,
    )


def main(argv=None):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)
    try:
        from dotenv import load_dotenv

        load_dotenv()
    except ImportError:
        pass
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--once", action="store_true", help="One request, then exit with its code")
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "aviation.api"))
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--airlines", default=os.getenv("AVIATIONSTACK_AIRLINES", AIRLINES))
    parser.add_argument("--scheme", default=os.getenv("AVIATIONSTACK_SCHEME", "https"))
    # 8 h: 93 requests in a 31-day month, under the free plan's 100 (hourly polling would be about 720)
    parser.add_argument("--poll-seconds", type=int, default=int(os.getenv("AVIATIONSTACK_POLL_SECONDS") or 28800))
    args = parser.parse_args(argv)
    airlines = [a.strip() for a in args.airlines.split(",") if a.strip()]
    if not airlines:
        parser.error("--airlines is empty")
    if args.scheme not in ("https", "http"):
        parser.error("--scheme must be https or http")
    api_key = os.getenv("AVIATIONSTACK_API_KEY")
    if not api_key:
        raise SystemExit("Missing environment variable: AVIATIONSTACK_API_KEY")

    import requests

    producer = kafka_producer(args.bootstrap)
    try:
        while True:
            now = dt.datetime.now(dt.timezone.utc)
            code = poll_once(requests.get, producer, args.topic, api_key, airline_for(now, airlines), args.scheme, now)
            if args.once or code in (QUOTA, HTTPS_REFUSED):
                return code
            time.sleep(args.poll_seconds)  # every request counts against the monthly quota
    finally:
        producer.close()


if __name__ == "__main__":
    raise SystemExit(main())
