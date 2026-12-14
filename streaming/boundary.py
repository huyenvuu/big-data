"""The batch boundary D: the last day closed on every partition of the replay topic.

Stand-in for TV2's compute_boundary (spec 8.3), which will read the raw archive instead of Kafka.
The published boundary is a small JSON file written last by `publish`, the one commit point of a
batch cycle. It also holds an epoch that `reset` (k8s/demo.sh reset, after recreating the topic)
raises: a boundary computed from the old topic cannot be published over the new one, even when both
read "nothing published yet".

    python -m streaming.boundary compute --published /shared/views/boundary.json --xcom /airflow/xcom/return.json
    python -m streaming.boundary publish --published /shared/views/boundary.json --boundary 2024-07-16 \
        --expected 2024-07-15 --epoch 3
    python -m streaming.boundary reset --published /shared/views/boundary.json
"""
import argparse
import contextlib
import datetime as dt
import fcntl
import json
import os
import tempfile
from pathlib import Path


def boundary_of(last_closed, partitions):
    """D, or None while some partition has no closed day."""
    if not partitions or any(last_closed.get(p) is None for p in partitions):
        return None
    return min(last_closed[p] for p in partitions)


def read_state(path):
    """(published boundary or None, epoch). No file: (None, 0); a file from before epochs: epoch 0."""
    path = Path(path)
    if not path.exists():
        return None, 0
    data = json.loads(path.read_text(encoding="utf-8"))
    day = data.get("boundary")
    return (dt.date.fromisoformat(day) if day else None), int(data.get("epoch", 0))


def read_published(path):
    return read_state(path)[0]


class Conflict(Exception):
    """The published boundary is not the one the cycle computed from, or would move backwards."""


def current(path, floor=None):
    """The published boundary; with nothing published, the last day of the master (floor)."""
    return read_published(path) or floor


@contextlib.contextmanager
def locked(path):
    """Hold an exclusive lock next to the file for one read-compare-write (all writers are on one host)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path.with_name(path.name + ".lock"), "w", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def write(path, day, epoch):
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=path.name, suffix=".tmp")  # one per writer
    os.fchmod(fd, 0o644)  # mkstemp makes it 0600: readers run as other users
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump({"boundary": day.isoformat() if day else None, "epoch": epoch,
                   "at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")}, f)
    os.replace(tmp, path)  # a reader sees the old boundary or the new one, never half a file


def publish(path, day, expected, floor=None, epoch=None):
    """Write D under a lock, only over what compute_boundary read: the same epoch (no reset since)
    and the same boundary (`expected`, no other cycle since), and only forward. Publishing the D that
    is already there is a no-op, so a retry after a write whose task then failed succeeds.
    Returns whether it wrote."""
    path = Path(path)
    with locked(path):
        published, now_epoch = read_state(path)
        now = published or floor
        if epoch is not None and now_epoch != epoch:
            raise Conflict(f"the boundary file is at epoch {now_epoch}, but this cycle computed at epoch {epoch} "
                           "(the topic was reset since): run a new cycle")
        if published == day:
            return False
        if now != expected:
            raise Conflict(f"the published boundary is {now}, but this cycle computed from {expected}: run a new cycle")
        if now is not None and day <= now:
            raise Conflict(f"{day} is not after the published boundary {now}")
        write(path, day, now_epoch)
    return True


def reset(path):
    """Nothing published, at a new epoch. Returns the epoch."""
    path = Path(path)
    with locked(path):
        epoch = read_state(path)[1] + 1
        write(path, None, epoch)
    return epoch


def result(boundary, published, floor=None, epoch=0):
    """compute_boundary's XCom. `floor` is the last day of the master dataset: days up to it are
    already in the batch layer, so they are never new work (spec v2 8.3)."""
    published = published or floor
    iso = lambda d: d.isoformat() if d else None  # noqa: E731
    return {"boundary": iso(boundary), "published": iso(published), "epoch": epoch,
            "new": boundary is not None and (published is None or boundary > published)}


def int_or_none(text):
    return None if text in ("", "None") else int(text)


def date_or_none(text):
    """argparse type: YYYY-MM-DD, or ""/"None" (an XCom of None rendered by Jinja) for none."""
    return None if text in ("", "None") else dt.date.fromisoformat(text)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=["compute", "publish", "reset"])
    parser.add_argument("--published", required=True)
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default="aviation.replay")
    parser.add_argument("--xcom", help="Write the result here too (KubernetesPodOperator do_xcom_push)")
    parser.add_argument("--boundary", type=dt.date.fromisoformat)
    parser.add_argument("--expected", type=date_or_none, default=None,
                        help="publish: the published boundary compute_boundary read (its XCom)")
    parser.add_argument("--epoch", type=int_or_none, default=None,
                        help="publish: the epoch compute_boundary read (its XCom)")
    parser.add_argument("--floor", type=date_or_none, default=None,
                        help="Last day of the master dataset: what counts as published when nothing is")
    args = parser.parse_args(argv)
    if args.action == "reset":
        print(json.dumps({"published": None, "epoch": reset(args.published)}))
        return
    if args.action == "publish":
        if args.boundary is None:
            parser.error("publish needs --boundary")
        try:
            wrote = publish(args.published, args.boundary, args.expected, args.floor, args.epoch)
        except Conflict as e:
            raise SystemExit(str(e)) from None
        print(json.dumps({"published": args.boundary.isoformat(), "written": wrote}))
        return

    from kafka import KafkaConsumer

    from streaming.replay import last_closed_days

    # the file first: a reset recreates the topic, then raises the epoch, so a topic read after the
    # epoch is never older than the epoch (read the other way round, an old D could pair with a new epoch)
    published, epoch = read_state(args.published)
    consumer = KafkaConsumer(bootstrap_servers=args.bootstrap.split(","), group_id=None, enable_auto_commit=False)
    try:
        partitions = sorted(consumer.partitions_for_topic(args.topic) or ())
        last_closed, _ = last_closed_days(consumer, args.topic)
    finally:
        consumer.close()
    out = result(boundary_of(last_closed, partitions), published, args.floor, epoch)
    print(json.dumps(out))
    if args.xcom:
        Path(args.xcom).parent.mkdir(parents=True, exist_ok=True)
        Path(args.xcom).write_text(json.dumps(out), encoding="utf-8")


if __name__ == "__main__":
    main()
