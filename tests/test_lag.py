import json

from streaming import lag

OFFSETS = 'v1\n{"batchWatermarkMs":0,"batchTimestampMs":1,"conf":{}}\n{"aviation.replay":{"2":30,"1":20,"0":10}}'


def write_query(root, name, offsets, commits):
    """A Structured Streaming checkpoint: offsets/<id> is planned, commits/<id> is done."""
    (root / name / "offsets").mkdir(parents=True)
    (root / name / "commits").mkdir(parents=True)
    for batch, text in offsets.items():
        (root / name / "offsets" / str(batch)).write_text(text)
    for batch in commits:
        (root / name / "commits" / str(batch)).write_text('v1\n{"nextBatchWatermarkMs":0}')


def test_parse_offsets_file():
    assert lag.parse_offsets(OFFSETS) == {"aviation.replay": {0: 10, 1: 20, 2: 30}}


def test_processed_offsets_are_those_of_the_last_committed_batch(tmp_path):
    newer = OFFSETS.replace('"0":10', '"0":99')
    # batch 10 sorts before 9 as text, and batch 11 is planned but not done yet
    write_query(tmp_path, "airport_windows", {9: OFFSETS, 10: OFFSETS.replace('"0":10', '"0":15'), 11: newer},
                commits=[9, 10])
    assert lag.processed(tmp_path / "airport_windows") == {"aviation.replay": {0: 15, 1: 20, 2: 30}}


def test_a_query_with_no_committed_batch_has_processed_nothing(tmp_path):
    write_query(tmp_path, "airport_windows", {0: OFFSETS}, commits=[])
    assert lag.processed(tmp_path / "airport_windows") == {}


def test_queries_are_the_folders_with_offsets(tmp_path):
    write_query(tmp_path, "airport_windows", {0: OFFSETS}, commits=[0])
    write_query(tmp_path, "airline_windows", {0: OFFSETS}, commits=[0])
    (tmp_path / "sources").mkdir()
    assert lag.queries(tmp_path) == ["airline_windows", "airport_windows"]


def test_lag_per_partition():
    rows = lag.partition_lag(end={0: 12, 1: 20, 2: 45}, beginning={0: 0, 1: 0, 2: 0}, done={0: 10, 1: 20, 2: 30})
    assert rows == {0: 2, 1: 0, 2: 15}


def test_a_partition_not_read_yet_lags_by_what_is_still_kept():
    # startingOffsets=earliest: the query will read from the first offset the topic still has
    assert lag.partition_lag(end={0: 50}, beginning={0: 20}, done={}) == {0: 30}


def test_report_sums_partitions(tmp_path):
    write_query(tmp_path, "airport_windows", {0: OFFSETS}, commits=[0])

    class Consumer:
        def partitions_for_topic(self, topic):
            return {0, 1, 2}

        def end_offsets(self, tps):
            return {tp: 40 for tp in tps}

        def beginning_offsets(self, tps):
            return {tp: 0 for tp in tps}

    report = lag.report(Consumer(), tmp_path, "aviation.replay")
    assert report == {"airport_windows": {"partitions": {0: 30, 1: 20, 2: 10}, "total": 60}}
    json.dumps(report)  # printable as JSON


def test_a_source_without_offsets_yet_is_skipped():
    # Spark writes "-" for a source that has no offset yet in a query with several sources
    text = 'v1\n{"batchWatermarkMs":0}\n-\n{"aviation.replay":{"0":4}}'
    assert lag.parse_offsets(text) == {"aviation.replay": {0: 4}}
