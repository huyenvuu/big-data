import datetime as dt
import json

import pytest

from streaming import boundary

D = dt.date(2024, 7, 15)


def test_boundary_is_the_last_day_closed_on_every_partition():
    assert boundary.boundary_of({0: D, 1: D + dt.timedelta(days=1), 2: D}, partitions=[0, 1, 2]) == D


def test_no_boundary_until_every_partition_closed_a_day():
    assert boundary.boundary_of({0: D, 1: D}, partitions=[0, 1, 2]) is None


def test_published_boundary_round_trip(tmp_path):
    path = tmp_path / "views" / "boundary.json"
    assert boundary.read_published(path) is None
    boundary.publish(path, D, expected=None)
    assert boundary.read_published(path) == D
    assert json.loads(path.read_text())["boundary"] == "2024-07-15"


def test_xcom_says_whether_there_is_new_work(tmp_path):
    out = boundary.result(D, published=D - dt.timedelta(days=1))
    assert out == {"boundary": "2024-07-15", "published": "2024-07-14", "epoch": 0, "new": True}
    assert boundary.result(D, published=D)["new"] is False
    assert boundary.result(None, published=None) == {"boundary": None, "published": None, "epoch": 0,
                                                         "new": False}


def test_boundary_none_when_a_partition_reports_no_close():
    # streaming.replay.last_closed_days gives None for a partition with nothing closed yet
    assert boundary.boundary_of({0: D, 1: None, 2: D}, partitions=[0, 1, 2]) is None


FLOOR = dt.date(2026, 6, 30)  # last day of the master dataset


def test_nothing_published_means_the_end_of_the_master():
    # spec v2 8.3: D starts after the master; days the master already has are never "new"
    assert boundary.result(dt.date(2024, 7, 3), published=None, floor=FLOOR)["new"] is False
    out = boundary.result(dt.date(2026, 7, 2), published=None, floor=FLOOR)
    assert out == {"boundary": "2026-07-02", "published": "2026-06-30", "epoch": 0, "new": True}


def test_publish_moves_only_forward_from_what_the_cycle_read(tmp_path):
    path = tmp_path / "boundary.json"
    boundary.publish(path, D, expected=None)
    later = D + dt.timedelta(days=2)
    boundary.publish(path, later, expected=D)
    assert boundary.read_published(path) == later


def test_publish_refuses_when_the_boundary_changed_since_compute(tmp_path):
    # a reset (file deleted) or another cycle ran between compute_boundary and publish
    path = tmp_path / "boundary.json"
    boundary.publish(path, D, expected=None)
    with pytest.raises(boundary.Conflict):
        boundary.publish(path, D + dt.timedelta(days=1), expected=D - dt.timedelta(days=1))
    path.unlink()
    with pytest.raises(boundary.Conflict):
        boundary.publish(path, D + dt.timedelta(days=1), expected=D)
    assert not path.exists()


def test_publish_never_moves_backwards(tmp_path):
    path = tmp_path / "boundary.json"
    boundary.publish(path, D, expected=None)
    with pytest.raises(boundary.Conflict):
        boundary.publish(path, D - dt.timedelta(days=1), expected=D)


def test_a_retry_after_the_write_succeeds_without_writing(tmp_path):
    # the publish pod wrote D, then its task failed (eviction, API error): the retry must not go red
    path = tmp_path / "boundary.json"
    assert boundary.publish(path, D, expected=None, epoch=0) is True
    assert boundary.publish(path, D, expected=None, epoch=0) is False
    assert boundary.read_published(path) == D


def test_a_reset_between_compute_and_publish_is_a_conflict_even_from_nothing_published(tmp_path):
    # compute_boundary read "nothing published" (floor) on the old topic; a reset recreated the topic
    # and left "nothing published" again: the boundary values match, the epochs do not
    path, LATER = tmp_path / "boundary.json", dt.date(2026, 7, 2)
    published, epoch = boundary.read_state(path)
    assert (published, epoch) == (None, 0)
    assert boundary.reset(path) == 1
    with pytest.raises(boundary.Conflict, match="epoch"):
        boundary.publish(path, LATER, expected=FLOOR, floor=FLOOR, epoch=epoch)
    assert boundary.read_state(path) == (None, 1)
    boundary.publish(path, LATER, expected=FLOOR, floor=FLOOR, epoch=1)
    assert boundary.read_state(path) == (LATER, 1)
    assert boundary.reset(path) == 2 and boundary.read_state(path) == (None, 2)


def test_a_file_from_before_epochs_is_epoch_zero(tmp_path):
    path = tmp_path / "boundary.json"
    path.write_text('{"boundary": "2024-07-16", "at": "2026-12-12T00:00:00+00:00"}', encoding="utf-8")
    assert boundary.read_state(path) == (dt.date(2024, 7, 16), 0)


def test_writers_leave_no_temporary_file(tmp_path):
    path = tmp_path / "boundary.json"
    boundary.publish(path, D, expected=None)
    boundary.reset(path)
    assert sorted(p.name for p in tmp_path.iterdir()) == ["boundary.json", "boundary.json.lock"]


def test_publish_cli_takes_the_xcom_as_jinja_renders_it(tmp_path):
    path = str(tmp_path / "boundary.json")
    # nothing published yet: the XCom's published is None, rendered as "None"
    boundary.main(["publish", "--published", path, "--boundary", "2024-07-16", "--expected", "None"])
    assert boundary.read_published(path) == dt.date(2024, 7, 16)
    with pytest.raises(SystemExit, match="computed from None"):
        boundary.main(["publish", "--published", path, "--boundary", "2024-07-17", "--expected", "None"])


def test_reset_and_publish_cli_carry_the_epoch(tmp_path, capsys):
    path = str(tmp_path / "boundary.json")
    boundary.main(["reset", "--published", path])
    assert '"epoch": 1' in capsys.readouterr().out
    with pytest.raises(SystemExit, match="epoch"):
        boundary.main(["publish", "--published", path, "--boundary", "2024-07-16", "--expected", "None",
                       "--epoch", "0"])
    boundary.main(["publish", "--published", path, "--boundary", "2024-07-16", "--expected", "None", "--epoch", "1"])
    assert boundary.read_state(path) == (dt.date(2024, 7, 16), 1)


def test_compute_reads_the_epoch_before_the_topic(tmp_path, monkeypatch, capsys):
    # a reset between the two reads must leave compute with the old epoch, so its D is refused
    import json

    import kafka

    from streaming import replay

    path = tmp_path / "boundary.json"

    class Consumer:
        def __init__(self, **config):
            pass

        def partitions_for_topic(self, topic):
            return {0}

        def close(self):
            pass

    def read_old_topic_then_reset(consumer, topic):
        boundary.reset(path)  # demo.sh reset runs while compute reads Kafka
        return {0: dt.date(2026, 7, 5)}, False

    monkeypatch.setattr(kafka, "KafkaConsumer", Consumer)
    monkeypatch.setattr(replay, "last_closed_days", read_old_topic_then_reset)
    boundary.main(["compute", "--published", str(path), "--floor", "2026-06-30"])
    out = json.loads(capsys.readouterr().out)
    assert out["epoch"] == 0 and out["new"] is True
    with pytest.raises(boundary.Conflict, match="epoch"):
        boundary.publish(path, dt.date(2026, 7, 5), expected=FLOOR, floor=FLOOR, epoch=out["epoch"])


def test_the_published_file_is_readable_by_everyone(tmp_path):
    path = tmp_path / "boundary.json"
    boundary.reset(path)
    assert path.stat().st_mode & 0o777 == 0o644
