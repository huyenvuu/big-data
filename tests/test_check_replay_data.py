"""benchmarks/kafka/check_replay_data.py: the K1 facts about the months the replay sends."""
import datetime as dt

from benchmarks.kafka import check_replay_data as k1

DAY = dt.date(2026, 7, 1)


def row(number=100, origin="ATL", dest="BHM", dep=1000, arr=1055, elapsed=55.0, delay=0.0, arr_delay=0.0,
        cancelled=0.0, diverted=0.0, day=DAY, airline="DL"):
    return {"FlightDate": day, "Reporting_Airline": airline, "Flight_Number_Reporting_Airline": number,
            "Origin": origin, "Dest": dest, "CRSDepTime": dep, "CRSArrTime": arr, "CRSElapsedTime": elapsed,
            "DepDelay": delay, "ArrDelay": arr_delay, "Cancelled": cancelled, "Diverted": diverted}


def test_partition_is_the_java_clients_murmur2():
    # vectors from Kafka's own UtilsTest.testMurmur2; the Java client picks toPositive(murmur2) % n
    for text, java in (("21", -973932308), ("foobar", -790332482), ("a-little-bit-long-string", -985981536)):
        assert k1.partition(text, 1000) == (java & 0x7FFFFFFF) % 1000


def test_the_old_rule_puts_a_westward_short_hop_on_the_next_day():
    # ATL 10:00 (Eastern) -> BHM 09:55 (Central), 55 minutes: lands the same day
    result = k1.check([row(dep=1000, arr=955, elapsed=55.0)])
    assert result["f6_old_rule_wrong"] == 1
    assert result["flights"] == 1


def test_an_overnight_flight_is_right_under_both_rules():
    result = k1.check([row(dep=2300, arr=600, elapsed=300.0, origin="SFO", dest="JFK")])
    assert result["f6_old_rule_wrong"] == 0


def test_repeated_flight_keys_are_counted():
    result = k1.check([row(), row(), row(number=101)])
    assert result["duplicate_keys"] == 1
    assert result["duplicate_event_ids"] == 2  # departed and landed of the repeated flight


def test_messages_and_lateness_of_the_final_event():
    # departs 23:00 two hours late (01:00 next day), lands 04:00 + 120 min = 06:00 the next day
    late = row(dep=2300, arr=400, elapsed=300.0, delay=120.0, arr_delay=120.0, origin="SFO", dest="JFK")
    result = k1.check([late, row(number=7, cancelled=1.0, delay=None, arr_delay=None)])
    assert result["messages"] == 3  # departed + landed, and one cancelled
    assert result["final_after_day_max_minutes"] == 6 * 60
    assert sum(result["partitions_by_flight"]) == 3
    assert sum(result["partitions_by_airport"]) == 3


def test_a_final_event_before_its_departure_is_clamped():
    # arrives at its scheduled time although it left 3 hours late, with no arrival delay given
    result = k1.check([row(dep=1000, arr=1100, elapsed=60.0, delay=180.0, arr_delay=None)])
    assert result["clamped"] == 1


def test_how_far_before_its_day_a_flight_is_first_sent():
    # replay_schedule.merge_days loads day D only `horizon` before D's midnight: nothing of D may come earlier
    early = row(dep=10, arr=200, elapsed=110.0, delay=-30.0)  # 00:10 left 30 min early: 23:40 the day before
    result = k1.check([early, row(number=5)])
    assert result["first_before_day_max_minutes"] == 20
