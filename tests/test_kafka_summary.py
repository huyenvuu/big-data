from benchmarks.kafka import summary


def row(p, acks, comp, rate, p99, held=100, records=100):
    return {"partitions": p, "acks": acks, "compression": comp, "msg_per_s": rate, "mb_per_s": rate / 1000,
            "p99_ms": p99, "held": held, "records": records}


def test_median_and_range_per_configuration():
    rows = [row(3, "all", "gzip", r, ms) for r, ms in ((100, 9), (300, 7), (200, 8))] + [row(1, "1", "none", 50, 3)]
    table = summary.table(rows)
    assert table[0] == {"partitions": 1, "acks": "1", "compression": "none", "runs": 1,
                        "msg_per_s": 50, "msg_per_s_min": 50, "msg_per_s_max": 50,
                        "mb_per_s": 0.05, "p99_ms": 3, "count_ok": True}
    assert table[1]["msg_per_s"] == 200 and table[1]["msg_per_s_min"] == 100 and table[1]["msg_per_s_max"] == 300
    assert table[1]["p99_ms"] == 8


def test_a_run_whose_topic_does_not_hold_what_was_sent_is_flagged():
    table = summary.table([row(1, "1", "none", 50, 3, held=99)])
    assert table[0]["count_ok"] is False


def test_markdown_has_one_line_per_configuration():
    text = summary.markdown(summary.table([row(1, "1", "none", 50, 3), row(3, "all", "gzip", 80, 4)]))
    assert text.count("\n") == 3  # header, rule, two rows
