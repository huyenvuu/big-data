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
