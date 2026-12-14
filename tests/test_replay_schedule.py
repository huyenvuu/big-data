import datetime as dt
from collections import Counter

import pytest

from streaming import replay_schedule
from streaming.replay_events import Event
from streaming.replay_schedule import Delivery

D = dt.date(2024, 7, 19)
ONE_DAY = dt.timedelta(days=1)
T0 = dt.datetime(2024, 7, 19)


def make_events(day, n, early_minutes=0):
    """n events three minutes apart, from midnight of `day` minus early_minutes (early departures)."""
    start = dt.datetime.combine(day, dt.time()) - dt.timedelta(minutes=early_minutes)
    return [Event(start + dt.timedelta(minutes=3 * i), f"K{i}|{day}", {"id": (day.isoformat(), i)}) for i in range(n)]


def deliveries_for_two_days():
    return [
        x
        for d in (D, D + ONE_DAY)
        for x in replay_schedule.day_deliveries(make_events(day=d, n=100), d, 0.2, 120, 0.0, seed=3)
    ]


def test_deliveries_are_reproducible_per_day():
    evs = make_events(day=D, n=500)
    a = replay_schedule.day_deliveries(evs, D, 0.1, 90, 0.05, seed=42)
    b = replay_schedule.day_deliveries(evs, D, 0.1, 90, 0.05, seed=42)
    assert a == b and len(a) > 500
    assert all(x.day == D for x in a)


def test_merge_equals_full_sort_with_late_and_early():
    days = [D, D + ONE_DAY, D + 2 * ONE_DAY]
    per_day = {
        d: replay_schedule.day_deliveries(make_events(day=d, n=300, early_minutes=45), d, 0.2, 120, 0.0, 7)
        for d in days
    }
    merged = list(replay_schedule.merge_days(days, per_day.__getitem__, horizon=dt.timedelta(hours=4)))
    assert [x.at for x in merged] == sorted(x.at for d in days for x in per_day[d])
    assert len(merged) == sum(map(len, per_day.values()))


def test_merge_loads_at_most_two_days_ahead():
    loaded = []

    def load(d):
        loaded.append(d)
        return replay_schedule.day_deliveries(make_events(day=d, n=50), d, 0, 90, 0, 1)

    it = replay_schedule.merge_days([D + i * ONE_DAY for i in range(10)], load, horizon=dt.timedelta(hours=4))
    next(it)
    assert len(loaded) <= 2


def test_day_closes_after_its_last_delivery():
    ds = sorted(deliveries_for_two_days(), key=lambda x: x.at)
    counts = Counter(x.day for x in ds)
    out = list(replay_schedule.with_closes(ds, counts, partitions=[0, 1, 2]))
    first_close = next(i for i, (d, m, p) in enumerate(out) if m and m["day"] == D.isoformat())
    assert all(d.day != D for d, _, _ in out[first_close:] if d)


def test_exactly_one_close_per_day_and_partition():
    ds = sorted(deliveries_for_two_days(), key=lambda x: x.at)
    out = list(replay_schedule.with_closes(ds, Counter(x.day for x in ds), partitions=[0, 1, 2]))
    closes = [(m["day"], p) for _, m, p in out if m]
    assert sorted(closes) == sorted((d.isoformat(), p) for d in (D, D + ONE_DAY) for p in (0, 1, 2))


def test_days_close_in_order():
    # D has one very late message delivered after every message of D+1
    late = Delivery(at=T0 + dt.timedelta(days=2), day=D, key="X|D|ATL", message={"id": "late"})
    d1 = [
        Delivery(at=T0 + dt.timedelta(days=1, minutes=i), day=D + ONE_DAY, key=f"Y{i}", message={"id": i})
        for i in range(5)
    ]
    ds = sorted(d1 + [late], key=lambda x: x.at)
    out = list(replay_schedule.with_closes(ds, {D: 1, D + ONE_DAY: 5}, partitions=[0]))
    closes = [m["day"] for _, m, _ in out if m]
    assert closes == [D.isoformat(), (D + ONE_DAY).isoformat()]
    assert out.index((late, None, None)) < next(i for i, (_, m, _) in enumerate(out) if m)


def test_pacer_speed():
    p = replay_schedule.Pacer(speed=1440, rate=0, fast_until=None, start_label=T0, start_wall=100.0)
    assert p.delay(T0 + dt.timedelta(minutes=1440), sent=1, now=100.0) == pytest.approx(60.0)
    assert p.delay(T0 + dt.timedelta(minutes=1440), sent=1, now=170.0) == 0


def test_pacer_fast_until_then_speed():
    p = replay_schedule.Pacer(speed=1440, rate=0, fast_until=T0.date(), start_label=T0, start_wall=100.0)
    assert p.delay(T0 + dt.timedelta(hours=23), sent=1, now=100.0) == 0
    # the first paced label resets the reference: one day later costs 60 s from there
    p.delay(T0 + dt.timedelta(days=1), sent=2, now=105.0)
    assert p.delay(T0 + dt.timedelta(days=2), sent=3, now=105.0) == pytest.approx(60.0)


def test_pacer_rate():
    p = replay_schedule.Pacer(speed=None, rate=100, fast_until=None, start_label=T0, start_wall=0.0)
    assert p.delay(T0, sent=500, now=0.0) == pytest.approx(5.0)


def test_resume_day_is_the_minimum_over_partitions():
    assert replay_schedule.resume_day({0: D + ONE_DAY, 1: D, 2: D + ONE_DAY}) == D


def test_resume_day_needs_every_partition():
    assert replay_schedule.resume_day({0: D, 1: None, 2: D}) is None
    assert replay_schedule.resume_day({}) is None


def test_pacer_rate_counts_from_the_end_of_the_fast_phase():
    p = replay_schedule.Pacer(speed=None, rate=100, fast_until=T0.date(), start_label=T0, start_wall=0.0)
    assert p.delay(T0 + dt.timedelta(hours=23), sent=100000, now=50.0) == 0
    assert p.delay(T0 + dt.timedelta(days=1), sent=100001, now=50.0) == pytest.approx(0.0)
    assert p.delay(T0 + dt.timedelta(days=1), sent=100101, now=50.0) == pytest.approx(1.0)


def deliveries(day, n):
    return [Delivery(at=T0 + dt.timedelta(minutes=i), day=day, key=f"K{i}", message={"id": i}) for i in range(n)]


def test_fewer_messages_than_counted_is_an_error():
    # The day would never be closed, and the batch boundary would stop there without a word
    with pytest.raises(ValueError, match="2024-07-19: 1 counted message"):
        list(replay_schedule.with_closes(deliveries(D, 2), {D: 3}, partitions=[0]))


def test_a_message_after_its_day_closed_is_an_error():
    # A consumer that trusts day_closed would have absorbed the day without it
    with pytest.raises(ValueError, match="after day_closed"):
        list(replay_schedule.with_closes(deliveries(D, 3), {D: 2}, partitions=[0]))


def test_a_message_of_an_uncounted_day_is_an_error():
    with pytest.raises(ValueError, match="2024-07-20 was not counted"):
        list(replay_schedule.with_closes(deliveries(D + ONE_DAY, 1), {D: 0}, partitions=[0]))


def test_more_messages_than_counted_for_a_later_day_is_an_error():
    # D+1 cannot close before D, so its extra message would not come after its close: catch it on count
    ds = deliveries(D + ONE_DAY, 3) + deliveries(D, 1)
    with pytest.raises(ValueError, match="more messages than counted"):
        list(replay_schedule.with_closes(ds, {D: 1, D + ONE_DAY: 2}, partitions=[0]))


def test_resume_after_a_partial_close_skips_what_a_partition_already_closed():
    # killed between the closes of D: partition 0 has day_closed(D), partitions 1 and 2 do not,
    # so the run resumes at D. Partition 0 must get neither D's messages nor a second close of D.
    ds = sorted(deliveries_for_two_days(), key=lambda x: x.at)
    counts = Counter(x.day for x in ds)

    def partition_of(key):
        return sum(map(ord, key)) % 3

    out = list(replay_schedule.with_closes(ds, counts, partitions=[0, 1, 2],
                                           already={0: D, 1: D - ONE_DAY, 2: None}, partition_of=partition_of))
    sent = [(d.day, partition_of(d.key)) for d, _, _ in out if d]
    assert (D, 0) not in sent
    assert {(D, 1), (D, 2), (D + ONE_DAY, 0)} <= set(sent)
    closes = sorted((m["day"], p) for _, m, p in out if m)
    assert closes == sorted([(D.isoformat(), 1), (D.isoformat(), 2)]
                            + [((D + ONE_DAY).isoformat(), p) for p in (0, 1, 2)])
    assert len(sent) == len(ds) - sum(1 for x in ds if x.day == D and partition_of(x.key) == 0)


def with_ids(ds):
    """The deliveries with an event_id, as the replay's messages have."""
    return [d._replace(message={"event_id": f"{d.key}|{i}"}) for i, d in enumerate(ds)]


def test_resume_skips_what_the_topic_holds_after_its_last_close():
    # killed mid-day: the first 30 messages are in the topic (after the last close), the day is not closed
    ds = with_ids(sorted(deliveries_for_two_days(), key=lambda x: x.at))
    counts = Counter(x.day for x in ds)
    present = Counter(d.message["event_id"] for d in ds[:30])
    out = list(replay_schedule.with_closes(ds, counts, partitions=[0, 1], present=present))
    sent = [d for d, _, _ in out if d]
    assert sent == ds[30:]
    # the skipped messages still count: both days close on both partitions
    assert sorted((m["day"], p) for _, m, p in out if m) == sorted(
        (day.isoformat(), p) for day in (D, D + ONE_DAY) for p in (0, 1))
    assert not +present  # every id the topic held was matched


def test_resume_sends_the_second_copy_of_a_duplicate_the_topic_holds_once():
    d = with_ids([Delivery(T0, D, "K1", {})])[0]
    out = list(replay_schedule.with_closes([d, d], {D: 2}, partitions=[0], present=Counter([d.message["event_id"]])))
    assert [x for x, _, _ in out if x] == [d]


def test_a_message_far_ahead_of_an_open_day_is_an_error():
    # read_tail looks for the messages of days not closed only CLOSE_LAG_DAYS back
    early = dt.date(2024, 7, 1)
    late = early + dt.timedelta(days=replay_schedule.CLOSE_LAG_DAYS)
    deliveries = [Delivery(dt.datetime(2024, 7, 1, 8), early, "A", {}),
                  Delivery(dt.datetime(2024, 7, 5, 8), late, "B", {}),
                  Delivery(dt.datetime(2024, 7, 5, 9), early, "A", {})]
    with pytest.raises(ValueError, match="before 2024-07-01 is closed"):
        list(replay_schedule.with_closes(deliveries, {early: 2, late: 1}, [0]))


def test_close_lag_check_refuses_a_day_that_ends_too_late():
    day, horizon = dt.date(2024, 7, 1), dt.timedelta(hours=3)
    limit = dt.datetime(2024, 7, 4, 21)  # midnight of day + 4, less the horizon
    replay_schedule.check_close_lag(day, [Delivery(limit - dt.timedelta(seconds=1), day, "A", {})], horizon)
    replay_schedule.check_close_lag(day, [], horizon)
    with pytest.raises(ValueError, match="CLOSE_LAG_DAYS"):
        replay_schedule.check_close_lag(day, [Delivery(limit, day, "A", {})], horizon)
