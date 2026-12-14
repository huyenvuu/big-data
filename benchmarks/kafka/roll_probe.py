"""E10 probe: write while the brokers roll, and watch the in-sync replicas.

Sends one 100-byte message every 50 ms to bench.p3 with the producer settings of streaming/replay.py
(acks=all, idempotent, linger 50 ms, gzip, kafka-python defaults otherwise) and polls the ISR of
aviation.replay and bench.p3 once a second. Stops when /tmp/stop-probe exists or after DURATION
seconds, then prints one JSON line: messages sent, acknowledged and failed, the slowest
acknowledgement, the smallest ISR seen and the seconds spent below min.insync.replicas (2).

    python3 - [DURATION] < benchmarks/kafka/roll_probe.py      (inside a pod with kafka-python)
"""
import collections
import json
import os
import sys
import time

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient

BOOTSTRAP = os.environ.get("BOOTSTRAP", "kafka:9092")
TOPICS = ["aviation.replay", "bench.p3"]
STOP = "/tmp/stop-probe"


def main(duration):
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all", enable_idempotence=True, linger_ms=50,
                             compression_type="gzip")
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP, request_timeout_ms=5000)
    counts = collections.Counter()
    errors = collections.Counter()
    slowest = [0.0]
    min_isr = dict.fromkeys(TOPICS, 3)
    below = dict.fromkeys(TOPICS, 0.0)

    def acked(sent_at, _metadata):  # add_callback passes its own arguments first
        counts["acked"] += 1
        slowest[0] = max(slowest[0], time.time() - sent_at)

    def failed(exc):
        counts["failed"] += 1
        errors[type(exc).__name__] += 1

    start = last_poll = time.time()
    while time.time() - start < duration and not os.path.exists(STOP):
        now = time.time()
        try:
            future = producer.send("bench.p3", b"x" * 100)
            future.add_callback(acked, now)
            future.add_errback(failed)
            counts["sent"] += 1
        except Exception as exc:  # noqa: BLE001 - every refusal is a result
            failed(exc)
        if now - last_poll >= 1.0:
            try:
                for topic in admin.describe_topics(TOPICS):
                    smallest = min(len(p["isr"]) for p in topic["partitions"])
                    min_isr[topic["topic"]] = min(min_isr[topic["topic"]], smallest)
                    if smallest < 2:
                        below[topic["topic"]] += now - last_poll
            except Exception as exc:  # noqa: BLE001 - a broker going away mid-call is expected
                errors["describe_" + type(exc).__name__] += 1
            last_poll = now
        time.sleep(0.05)
    producer.flush(timeout=120)
    return {"seconds": round(time.time() - start), "sent": counts["sent"], "acked": counts["acked"],
            "failed": counts["failed"], "errors": dict(errors), "max_ack_s": round(slowest[0], 2),
            "min_isr": min_isr, "seconds_below_min_isr": {k: round(v) for k, v in below.items()}}


if __name__ == "__main__":
    print(json.dumps(main(float(sys.argv[1]) if len(sys.argv) > 1 else 900)))
