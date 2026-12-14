"""Delivery schedule of the replay: per-day late/duplicate messages, a lazy merge over days,
day_closed markers and the event-time pacer."""

import datetime as dt
import heapq
import random
from typing import NamedTuple

from streaming.replay_events import day_closed

# A message of day X never goes out before day X - CLOSE_LAG_DAYS is closed, so a resumed run finds
# every message of the days a partition has not closed after the close of CLOSE_LAG_DAYS - 1 days
# before its last one (replay.read_tail). On the holdout the latest final event comes 3,511 minutes
# after its day ends (K1), well inside the 4 days.
CLOSE_LAG_DAYS = 4


class Delivery(NamedTuple):
    at: dt.datetime
    day: dt.date
    key: str
    message: dict


def day_deliveries(events, day, late_fraction, late_minutes, duplicate_fraction, seed):
    """The deliveries of one day, sorted by time.

    A late message is delivered late_minutes after its event time; a duplicate is a second
    copy 1-10 minutes after the first. Each day has its own random stream, so a day gives the
    same deliveries whether the replay starts there or runs through it.
    """
    chance = random.Random(f"{seed}:{day.isoformat()}")
    queue = []
    for i, (moment, key, message) in enumerate(events):
        arrives = moment
        if chance.random() < late_fraction:
            arrives += dt.timedelta(minutes=late_minutes)
        queue.append((arrives, i, Delivery(arrives, day, key, message)))
        if chance.random() < duplicate_fraction:
            again = arrives + dt.timedelta(minutes=chance.randint(1, 10))
            queue.append((again, i, Delivery(again, day, key, message)))
    queue.sort(key=lambda q: (q[0], q[1]))
    return [d for _, _, d in queue]


def merge_days(days, load, horizon):
    """Yield the deliveries of `days` (sorted) in time order, loading a day only when needed.

    A day's deliveries all fall at or after its midnight minus `horizon`, so the next day is
    loaded before anything at or after that moment leaves the heap.
    """
    days = list(days)
    heap = []
    seq = 0
    loaded = 0

    def push(day):
        nonlocal seq
        for d in load(day):
            heapq.heappush(heap, (d.at, seq, d))
            seq += 1

    while True:
        while loaded < len(days) and (
            not heap or heap[0][0] >= dt.datetime.combine(days[loaded], dt.time()) - horizon
        ):
            push(days[loaded])
            loaded += 1
        if not heap:
            return
        yield heapq.heappop(heap)[2]


def check_close_lag(day, deliveries, horizon):
    """Refuse a day whose last delivery comes so late that the next days' messages would go out
    before it closes by more than with_closes allows (see CLOSE_LAG_DAYS)."""
    if not deliveries:
        return
    latest = max(d.at for d in deliveries)
    limit = dt.datetime.combine(day + dt.timedelta(days=CLOSE_LAG_DAYS), dt.time()) - horizon
    if latest >= limit:
        raise ValueError(f"{day}: a message is delivered at {latest}, later than {limit}: a resumed run "
                         f"would not find what was sent after it (CLOSE_LAG_DAYS = {CLOSE_LAG_DAYS})")


def with_closes(deliveries, counts, partitions, already=None, partition_of=None, present=None):
    """Yield (delivery, None, None) per delivery and (None, day_closed message, partition) once
    per day and partition, as soon as a day and every day before it have no message left.

    already: the last day each partition closed in an earlier run, when a run that was killed
    between the closes of one day resumes at that day. A partition that closed the day already
    holds all its messages (they are flushed before the closes), so its messages of that day are
    counted but not sent again, and its close is not repeated. partition_of(key) gives the
    partition the producer puts a key in.

    present: a Counter of the event ids the topic holds after each partition's last close, i.e.
    messages a killed run handed over before its day closed. Each is counted but not sent again,
    as many times as the topic holds it (a duplicate sent on purpose keeps its second copy). The
    Counter is consumed: what is left matched no message of this run.
    """
    left = dict(counts)
    pending = sorted(left)
    closed = set()
    already = {p: d for p, d in (already or {}).items() if d is not None}
    if already and partition_of is None:
        raise ValueError("already needs partition_of")

    def done(day, partition):
        return partition in already and day <= already[partition]

    def closes():
        while pending and left[pending[0]] <= 0:
            day = pending.pop(0)
            closed.add(day)
            for p in partitions:
                if not done(day, p):
                    yield None, day_closed(day, p), p

    # The counts come from a first pass over the same days: any mismatch means a consumer that
    # trusts day_closed would absorb a day with a message missing, or wait for it forever.
    yield from closes()
    for d in deliveries:
        if d.day not in left:
            raise ValueError(f"A message of {d.day} was not counted")
        if d.day in closed:
            raise ValueError(f"A message of {d.day} comes after day_closed of that day")
        if left[d.day] <= 0:
            raise ValueError(f"{d.day} has more messages than counted")
        if pending and (d.day - pending[0]).days >= CLOSE_LAG_DAYS:
            raise ValueError(f"A message of {d.day} comes before {pending[0]} is closed")
        held = present and present[d.message.get("event_id")] > 0
        if held:
            present[d.message["event_id"]] -= 1
        elif not (already and done(d.day, partition_of(d.key))):
            yield d, None, None
        left[d.day] -= 1
        yield from closes()
    if pending:
        day = pending[0]
        raise ValueError(f"{day}: {left[day]} counted message(s) never came, so the day cannot close")


class Pacer:
    """Seconds to wait before sending the message labelled `label`.

    speed: event time runs `speed` times faster than the wall clock. fast_until: days up to
    this date go as fast as possible, and the first later label restarts the clock.
    rate: messages per second. Neither: no wait.
    """

    def __init__(self, speed, rate, fast_until, start_label, start_wall):
        self.speed = speed
        self.rate = rate
        self.fast_until = fast_until
        self.start_label = start_label
        self.start_wall = start_wall
        self.start_sent = 0

    def delay(self, label, sent, now):
        if self.fast_until is not None:
            if label.date() <= self.fast_until:
                return 0
            self.fast_until = None
            self.start_label, self.start_wall, self.start_sent = label, now, sent
        if self.speed:
            due = self.start_wall + (label - self.start_label).total_seconds() / self.speed
        elif self.rate:
            due = self.start_wall + (sent - self.start_sent) / self.rate
        else:
            return 0
        return max(0.0, due - now)


def resume_day(last_closed):
    """The day every partition has closed: the minimum of each partition's last closed day.
    None when a partition has closed no day yet (or there are no partitions)."""
    if not last_closed or any(d is None for d in last_closed.values()):
        return None
    return min(last_closed.values())
