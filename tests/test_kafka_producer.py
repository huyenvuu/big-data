"""The AviationStack poller: one request per run (--once), within the free quota of 100 a month."""
import datetime as dt
import json
from pathlib import Path

import pytest
import requests

from aviation_stack import kafka_producer as poller

SAMPLE = json.loads((Path(__file__).parent / "fixtures" / "aviation_sample.json").read_text(encoding="utf-8"))
NOW = dt.datetime(2026, 12, 10, 9, 30, tzinfo=dt.timezone.utc)
KEY = "secret-key-123"


class Response:
    def __init__(self, status, body):
        self.status_code, self._body = status, body

    def json(self):
        return self._body


class Get:
    """requests.get stand-in that records the calls."""

    def __init__(self, response=None, error=None):
        self.response, self.error, self.calls = response, error, []

    def __call__(self, url, params=None, timeout=None):
        self.calls.append((url, params, timeout))
        if self.error:
            raise self.error
        return self.response


class Future:
    def __init__(self, error=None):
        self.error = error

    def add_errback(self, f):
        if self.error:
            f(self.error)
        return self


class Producer:
    def __init__(self, refuse=False):
        self.sent, self.refuse, self.flushed = [], refuse, False

    def send(self, topic, key=None, value=None):
        self.sent.append((topic, key, value))
        return Future(RuntimeError("refused") if self.refuse else None)

    def flush(self):
        self.flushed = True


def run(response=None, error=None, producer=None, scheme="https"):
    get, producer = Get(response, error), producer or Producer()
    code = poller.poll_once(get, producer, "aviation.api", KEY, "DL", scheme, NOW)
    return code, get, producer


def test_airline_turns_every_eight_hours_in_a_fixed_order():
    airlines = ["AA", "DL", "UA"]
    slot = int(NOW.timestamp()) // (8 * 3600)
    assert poller.airline_for(NOW, airlines) == airlines[slot % 3]
    later = NOW + dt.timedelta(hours=8)
    assert poller.airline_for(later, airlines) == airlines[(slot + 1) % 3]
    start = dt.datetime.fromtimestamp(slot * 8 * 3600, dt.timezone.utc)  # 08:00 UTC
    assert poller.airline_for(start + dt.timedelta(hours=7, minutes=59), airlines) == poller.airline_for(start, airlines)


def test_one_request_sends_every_flight_with_its_key_and_poll_fields():
    code, get, producer = run(Response(200, {"data": SAMPLE}))
    assert code == 0
    assert len(get.calls) == 1
    url, params, timeout = get.calls[0]
    assert url == "https://api.aviationstack.com/v1/flights"
    assert params == {"access_key": KEY, "airline_iata": "DL"} and timeout
    assert len(producer.sent) == len(SAMPLE) and producer.flushed
    topic, key, value = producer.sent[0]
    first = SAMPLE[0]
    assert topic == "aviation.api"
    assert key == f"{first['flight']['iata']}|{first['flight_date']}"
    assert value["polled_at"] == "2026-12-10T09:30:00+00:00"
    assert value["poll_id"] == "20261210T093000Z-DL"
    assert {k: v for k, v in value.items() if k not in ("polled_at", "poll_id")} == first  # the record is kept as is


def test_usage_limit_exits_3_and_sends_nothing():
    body = {"error": {"code": "usage_limit_reached", "message": "Your monthly usage limit has been reached."}}
    code, get, producer = run(Response(200, body))
    assert code == poller.QUOTA and code == 3
    assert producer.sent == [] and len(get.calls) == 1  # no retry


def test_http_429_is_the_quota_too():
    assert run(Response(429, {}))[0] == poller.QUOTA


def test_https_refused_by_the_plan_exits_4_without_trying_http():
    body = {"error": {"code": "https_access_restricted", "message": "Access Restricted"}}
    code, get, _ = run(Response(200, body))
    assert code == poller.HTTPS_REFUSED == 4
    assert len(get.calls) == 1  # the key is never sent in clear text unless asked for


def test_plain_http_only_when_chosen():
    _, get, _ = run(Response(200, {"data": []}), scheme="http")
    assert get.calls[0][0] == "http://api.aviationstack.com/v1/flights"


def test_a_network_error_never_prints_the_key(caplog):
    error = requests.ConnectionError(f"Max retries exceeded with url: /v1/flights?access_key={KEY}&airline_iata=DL")
    code, _, producer = run(error=error)
    assert code == poller.FAILED
    assert KEY not in caplog.text
    assert producer.sent == []


def test_other_api_errors_fail_without_the_key(caplog):
    code, _, _ = run(Response(401, {"error": {"code": "invalid_access_key", "message": f"bad key {KEY}"}}))
    assert code == poller.FAILED
    assert KEY not in caplog.text


def test_a_message_kafka_refuses_fails_the_run():
    code, _, _ = run(Response(200, {"data": SAMPLE[:3]}), producer=Producer(refuse=True))
    assert code == poller.FAILED


def test_a_flight_without_iata_uses_airline_and_number():
    flight = {"flight_date": "2026-12-10", "airline": {"iata": "DL"}, "flight": {"iata": None, "number": "100"}}
    assert poller.message_key(flight) == "DL100|2026-12-10"
    assert poller.message_key({"flight_date": "2026-12-10", "flight": {}}) is None


@pytest.mark.parametrize("argv", [["--once", "--airlines", ""], ["--once", "--scheme", "ftp"]])
def test_bad_arguments_are_refused(argv, monkeypatch):
    monkeypatch.setenv("AVIATIONSTACK_API_KEY", KEY)
    with pytest.raises(SystemExit):
        poller.main(argv)
