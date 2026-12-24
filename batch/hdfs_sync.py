"""Copy the months of the local master dataset that HDFS does not have yet into HDFS.

k8s/hdfs-load.yaml copies the whole history once and then marks it _LOADED, so months
ingested later would never reach HDFS. This fills the gap, month by month:

  1. list /history/manifest in HDFS;
  2. for each local month whose manifest is missing there, send flights/YYYY_MM.parquet
     and then manifest/YYYY_MM.json through `hdfs dfs -put -` in the hdfs-client pod.

A month that batch/absorb.py built from the stream (manifest "source": "stream") counts as
missing too: the stream gives a provisional copy within minutes, BTS publishes the official
month two or three months later, and that copy then takes its place. absorb leaves a month whose
manifest names another source alone, so the official copy stays.

The manifest goes last, so a month whose copy was cut off has no manifest in HDFS (or still the
stream one) and is copied again on the next run; `hdfs dfs -put` itself writes to a ._COPYING_ file first.
The file is streamed through kubectl, which avoids the Windows path problems of kubectl cp.

Runs on your own machine through kubectl, or with --in-cluster under spark-submit in a pod that
mounts the master folders (the Airflow DAG aero_batch_hdfs), which copies with Hadoop's FileSystem.

Usage:
  python -m batch.hdfs_sync --master out/history            # copy what is missing
  python -m batch.hdfs_sync --master out/history --dry-run  # only show it
"""

import argparse
import json
import logging
import os
import subprocess

from batch import fs

logger = logging.getLogger(__name__)

# NOTE [THỐNG NHẤT TÊN]: context/namespace của kind và tên pod client HDFS, như trong k8s/*.sh
KUBECTL = ["kubectl", "--context", "kind-aero", "-n", "aero"]
CLIENT = "deploy/hdfs-client"
HDFS_HISTORY = "/history"
# What batch/absorb.py writes as "source" in the manifest of a month it built from the stream
STREAM_SOURCE = "stream"


def hdfs(*args, stdin=None, capture=True):
    command = KUBECTL + ["exec"] + (["-i"] if stdin else []) + [CLIENT, "--", "hdfs", "dfs", *args]
    return subprocess.run(command, stdin=stdin, capture_output=capture, text=stdin is None, check=True)


def hdfs_months():
    """Names like 2024_07 of the months whose manifest is in HDFS."""
    try:
        out = hdfs("-ls", "-C", f"{HDFS_HISTORY}/manifest").stdout
    except subprocess.CalledProcessError:
        return set()  # the folder does not exist yet
    return {os.path.basename(line.strip())[:-5] for line in out.splitlines() if line.strip().endswith(".json")}


def stream_months_in(text):
    """Names like 2026_07 of the stream months among manifests printed one after another."""
    decoder, months, i = json.JSONDecoder(), set(), 0
    while True:
        while i < len(text) and text[i].isspace():
            i += 1
        if i >= len(text):
            return months
        manifest, i = decoder.raw_decode(text, i)
        if manifest.get("source") == STREAM_SOURCE:
            months.add(f"{manifest['year']}_{manifest['month']:02d}")


def hdfs_stream_months():
    """Names of the months in HDFS that absorb built from the stream."""
    try:
        out = hdfs("-cat", f"{HDFS_HISTORY}/manifest/*.json").stdout
    except subprocess.CalledProcessError:
        return set()  # no manifest yet
    return stream_months_in(out)


def local_months(master):
    folder = os.path.join(master, "manifest")
    return {name[:-5] for name in os.listdir(folder) if name.endswith(".json")}


def put(local_path, hdfs_path):
    with open(local_path, "rb") as f:
        hdfs("-put", "-f", "-", hdfs_path, stdin=f)


def sync(master, dry_run=False):
    """Copy the missing months, and those HDFS has only from the stream. Returns their names."""
    local = local_months(master)
    stream = local & hdfs_stream_months()
    missing = sorted((local - hdfs_months()) | stream)
    logger.info("%d months missing in HDFS%s", len(missing), f": {missing[:12]}..." if missing else "")
    if stream:
        logger.info("%d of them are there from the stream only, replaced by BTS: %s", len(stream), sorted(stream))
    if dry_run or not missing:
        return missing
    hdfs("-mkdir", "-p", f"{HDFS_HISTORY}/flights", f"{HDFS_HISTORY}/manifest")
    for i, month in enumerate(missing, 1):
        parquet = os.path.join(master, "flights", f"{month}.parquet")
        if not os.path.exists(parquet):
            logger.warning("%s has a manifest but no Parquet file, skipped", month)
            continue
        put(parquet, f"{HDFS_HISTORY}/flights/{month}.parquet")
        put(os.path.join(master, "manifest", f"{month}.json"), f"{HDFS_HISTORY}/manifest/{month}.json")
        logger.info("[%d/%d] %s copied", i, len(missing), month)
    return missing


def sync_in_cluster(spark, masters, target=fs.HDFS + HDFS_HISTORY):
    """sync() without kubectl, for several master folders. Fails unless every month ends up in target."""
    wanted = {}
    for master in masters:
        if os.path.isdir(os.path.join(master, "manifest")):
            wanted.update({month: master for month in local_months(master)})

    def present():
        return {n[:-5] for n in fs.list_names(spark, fs.join(target, "manifest")) if n.endswith(".json")}

    def from_stream():
        """The wanted months that target has only as absorb built them from the stream."""
        if not present():
            return set()
        from pyspark.sql import functions as F

        manifests = spark.read.option("wholetext", True).text(fs.join(target, "manifest", "*.json"))
        rows = manifests.select(F.col("_metadata.file_name").alias("name"),
                                F.get_json_object("value", "$.source").alias("source"))
        stream = {r["name"][:-5] for r in rows.filter(F.col("source") == STREAM_SOURCE).collect()}
        return stream & set(wanted)

    stream = from_stream()
    missing = sorted((set(wanted) - present()) | stream)
    logger.info("%d of %d months missing in %s", len(missing), len(wanted), target)
    if stream:
        logger.info("%d of them are there from the stream only, replaced by BTS: %s", len(stream), sorted(stream))
    for folder in ("flights", "manifest"):
        fs.makedirs(spark, fs.join(target, folder))
    for month in missing:
        parquet = os.path.join(wanted[month], "flights", f"{month}.parquet")
        if not os.path.exists(parquet):
            logger.warning("%s has a manifest but no Parquet file, skipped", month)
            continue
        # The manifest goes last, as in sync(): until it does, a stream month still says stream
        fs.upload(spark, parquet, fs.join(target, "flights", f"{month}.parquet"))
        fs.upload(spark, os.path.join(wanted[month], "manifest", f"{month}.json"),
                  fs.join(target, "manifest", f"{month}.json"))
        logger.info("%s copied", month)
    left = sorted((set(wanted) - present()) | from_stream())
    if left:
        raise RuntimeError(f"{len(left)} months are not in {target}: {left[:10]}")
    return missing


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Copy new months of the master dataset into HDFS")
    parser.add_argument("--master", required=True, action="append",
                        help="Local master dataset folder (flights/ and manifest/); repeat with --in-cluster")
    parser.add_argument("--in-cluster", action="store_true", help="Copy with Spark's Hadoop client, not kubectl")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if args.in_cluster:
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.appName("aero-hdfs-sync").getOrCreate()
        sync_in_cluster(spark, args.master)
        spark.stop()
    else:
        sync(args.master[0], args.dry_run)


if __name__ == "__main__":
    main()
