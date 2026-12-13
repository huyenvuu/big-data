from benchmarks.kafka import audit


def flight(event_id, day="2024-07-15", kind="departed"):
    return {"event_type": kind, "event_id": event_id, "flight_date": day}


def close(day="2024-07-15"):
    return {"event_type": "day_closed", "day": day}


def test_counts_a_clean_topic():
    records = [(0, flight("a")), (0, flight("a2", kind="landed")), (0, close()), (1, flight("b")), (1, close())]
    assert audit.audit(records) == {
        "types": {"departed": 2, "landed": 1, "day_closed": 2},
        "distinct_ids": 3, "repeated_ids": 0, "closes": 2, "closes_repeated": 0, "after_close": 0,
    }


def test_finds_repeated_ids_and_messages_after_their_close():
    records = [(0, flight("a")), (0, close()), (0, flight("a")), (0, close())]
    result = audit.audit(records)
    assert result["repeated_ids"] == 1
    assert result["after_close"] == 1
    assert result["closes_repeated"] == 1


def test_the_end_marker_has_no_event_type():
    assert audit.audit([(2, {"flight_date": "2024-07-17"})])["types"] == {"other": 1}


def test_topic_growth_from_the_recorded_offsets():
    progress = {"run": {"offsets_before": {"0": 5, "1": 0}}, "offsets_after": {"0": 15, "1": 7, "2": 3}}
    assert audit.grew_by(progress) == 20


def test_repeated_ids_alone_are_not_a_violation():
    # a resumed replay resends the open day's messages; the stream job drops them as duplicates
    records = [(0, flight("a")), (0, flight("a")), (0, close())]
    assert audit.violations(audit.audit(records)) == []


def test_a_message_after_its_close_or_a_second_close_is_a_violation():
    records = [(0, flight("a")), (0, close()), (0, flight("b")), (0, close())]
    assert audit.violations(audit.audit(records)) == [
        "1 message(s) came after their day's day_closed", "1 day_closed marker(s) sent twice"]
