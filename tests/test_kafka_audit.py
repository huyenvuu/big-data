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
        "final_before_departed": 0,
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


def test_repeated_ids_are_a_violation_only_when_no_duplicate_was_sent_on_purpose():
    records = [(0, flight("a")), (0, flight("a")), (0, close())]
    assert audit.violations(audit.audit(records)) == []  # no progress file: nothing to compare with
    done = {"closes_sent": 1, "marker_sent": False, "offsets_after": {"0": 3}}
    seeded = {"sent": 2, **done, "run": {"duplicate_fraction": 0.01, "offsets_before": {"0": 0}}}
    assert audit.violations(audit.with_progress(audit.audit(records), seeded)) == []
    plain = {"sent": 2, **done, "run": {"duplicate_fraction": 0.0, "offsets_before": {"0": 0}}}
    assert audit.violations(audit.with_progress(audit.audit(records), plain)) == [
        "1 id(s) are in the topic more than once, with no duplicate sent on purpose"]


def test_a_topic_that_grew_by_other_than_what_the_run_sent_is_a_violation():
    # a lost message, or one sent again, shows as a growth that is not messages + closes + marker
    progress = {"sent": 10, "closes_sent": 3, "marker_sent": True,
                "run": {"offsets_before": {"0": 0}, "duplicate_fraction": 0.0}, "offsets_after": {"0": 14}}
    result = audit.with_progress(audit.audit([]), progress)
    assert result["expected_growth"] == 14 and audit.violations(result) == []
    progress["offsets_after"] = {"0": 13}
    assert audit.violations(audit.with_progress(audit.audit([]), progress)) == [
        "the topic grew by 13 during the last run, which sent 14"]
    # a killed attempt's file, or one from before closes_sent: --strict must not pass it silently
    old = {"sent": 10, "run": {"offsets_before": {"0": 0}}, "offsets_after": {"0": 99}}
    assert audit.violations(audit.with_progress(audit.audit([]), old)) == [
        "the progress file does not say what the last attempt sent: growth not checked"]


def test_reading_gives_up_when_nothing_comes():
    class Silent:
        def partitions_for_topic(self, topic):
            return {0}

        def assign(self, tps):
            pass

        def beginning_offsets(self, tps):
            return {tp: 0 for tp in tps}

        def end_offsets(self, tps):
            return {tp: 5 for tp in tps}

        def seek(self, tp, offset):
            pass

        def position(self, tp):
            return 0

        def poll(self, timeout_ms=0):
            return {}

    import pytest
    with pytest.raises(RuntimeError, match="nothing read"):
        list(audit.read_topic(Silent(), "t", idle_polls=3))


def test_a_message_after_its_close_or_a_second_close_is_a_violation():
    records = [(0, flight("a")), (0, close()), (0, flight("b")), (0, close())]
    assert audit.violations(audit.audit(records)) == [
        "1 message(s) came after their day's day_closed", "1 day_closed marker(s) sent twice"]


def test_a_final_event_ahead_of_its_flights_departure_is_a_violation():
    # model C: a flight's departed comes before its landed/diverted on the partition (same key)
    records = [(0, flight("AA1|2024-07-15|JFK|900|landed", kind="landed")),
               (0, flight("AA1|2024-07-15|JFK|900|departed")),
               (0, flight("AA2|2024-07-15|JFK|930|departed")),
               (0, flight("AA2|2024-07-15|JFK|930|landed", kind="landed")),
               (0, flight("AA3|2024-07-15|JFK|945|cancelled", kind="cancelled"))]
    result = audit.audit(records)
    assert result["final_before_departed"] == 1
    assert audit.violations(result) == ["1 flight(s) had their final event before their departed"]


def test_a_resent_departed_after_the_final_event_is_only_a_repeat():
    records = [(0, flight("AA1|2024-07-15|JFK|900|departed")),
               (0, flight("AA1|2024-07-15|JFK|900|landed", kind="landed")),
               (0, flight("AA1|2024-07-15|JFK|900|departed"))]
    result = audit.audit(records)
    assert result["final_before_departed"] == 0 and result["repeated_ids"] == 1
