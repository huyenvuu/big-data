"""The copy the Airflow job makes, with a local folder in place of HDFS."""
from batch import hdfs_sync


def month(folder, name, flights=b"parquet"):
    for sub, suffix, content in (("flights", "parquet", flights), ("manifest", "json", b"{}")):
        (folder / sub).mkdir(parents=True, exist_ok=True)
        (folder / sub / f"{name}.{suffix}").write_bytes(content)


def test_only_missing_months_of_every_folder_are_copied(spark, tmp_path):
    master, incoming, target = tmp_path / "master", tmp_path / "bts", tmp_path / "hdfs"
    month(master, "2026_06", b"june")
    month(incoming, "2026_10", b"october")
    folders = [str(master), str(incoming), str(tmp_path / "absent")]
    assert hdfs_sync.sync_in_cluster(spark, folders, str(target)) == ["2026_06", "2026_10"]
    assert (target / "flights" / "2026_10.parquet").read_bytes() == b"october"
    assert hdfs_sync.sync_in_cluster(spark, folders, str(target)) == []


def test_a_month_absorbed_from_the_stream_is_replaced_by_bts(spark, tmp_path):
    bts, target = tmp_path / "bts", tmp_path / "hdfs"
    month(target, "2026_07", b"stream copy")
    (target / "manifest" / "2026_07.json").write_text('{"year": 2026, "month": 7, "source": "stream"}')
    month(target, "2026_08", b"stream only")
    (target / "manifest" / "2026_08.json").write_text('{"year": 2026, "month": 8, "source": "stream"}')
    month(bts, "2026_07", b"official")
    (bts / "manifest" / "2026_07.json").write_text('{"year": 2026, "month": 7, "source": "https://bts"}')

    assert hdfs_sync.sync_in_cluster(spark, [str(bts)], str(target)) == ["2026_07"]
    assert (target / "flights" / "2026_07.parquet").read_bytes() == b"official"
    assert "bts" in (target / "manifest" / "2026_07.json").read_text()
    # August has no BTS copy yet: the stream one stays
    assert (target / "flights" / "2026_08.parquet").read_bytes() == b"stream only"
    assert hdfs_sync.sync_in_cluster(spark, [str(bts)], str(target)) == []


def test_stream_months_are_found_among_concatenated_manifests():
    text = ('{"year": 2026, "month": 6, "rows": 1, "source": "https://bts"}'
            '{"year": 2026, "month": 7, "rows": 2, "source": "stream", "complete": false}\n')
    assert hdfs_sync.stream_months_in(text) == {"2026_07"}
    assert hdfs_sync.stream_months_in("") == set()
