import json

from benchmarks.kafka import payload
from streaming.replay_events import Event


def test_one_message_per_line_in_event_order():
    events = [Event(None, "k2", {"b": "x\ny"}), Event(None, "k1", {"a": 1}), Event(None, "k3", {"c": 3})]
    lines = list(payload.lines(events, limit=2))
    assert [json.loads(line) for line in lines] == [{"b": "x\ny"}, {"a": 1}]
    assert all("\n" not in line for line in lines)  # the perf tool splits the file on newlines
