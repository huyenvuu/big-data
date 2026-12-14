# Cluster measurements

Batch optimisations, scaling, the streaming job, HDFS, a three-broker Kafka and Cassandra,
measured on a Kubernetes cluster on 4 and 7 December 2026.

**Scope.** The cluster is a local [kind](https://kind.sigs.k8s.io/) cluster: its three nodes are
containers on one physical machine, not a cloud service or separate servers. Spark runs on it in
cluster deploy mode, with the driver and executors as pods. Kafka, HDFS and Cassandra run as pods
too. The timings compare configurations on this machine; they do not predict the speed of another
one, and the scaling figures say nothing about network or disk limits between real servers. Losing
a broker, a DataNode or an executor is simulated by deleting its pod: the other copies live on the
same machine, so this shows the software recovering, not surviving the loss of a machine.

## The cluster

| | |
|---|---|
| Machine | Intel i5-12400F (6 cores, 12 threads), 15.8 GB RAM, Windows 11 |
| Docker 29.6.1 | 12 CPUs and 7.66 GB of memory |
| Kubernetes | v1.32.0 with kind v0.26.0: one control plane, two workers |
| Spark | 3.5.4; executors with 2 cores and 1 GB heap (768 MB in the streaming runs), driver 1 GB |
| Kafka | 3.7.1 in KRaft mode: **three brokers**, one per node, each also a controller. Topics have 3 partitions, 3 copies, `min.insync.replicas=2`. Stopped during the batch measurements |
| HDFS | Hadoop 3.3.6: one NameNode (no standby) and **three DataNodes**, one per node, 2 copies of each 128 MB block |
| Cassandra | 4.1, **one node**, replication factor 1 |
| Storage | The master dataset is on each worker's disk and, for the HDFS runs, in HDFS. Benchmark copies of the first runs, results and Spark event logs are in a Windows folder mounted into the nodes |

Node and pod listing: [evidence/cluster.txt](evidence/cluster.txt). The pod `smoke-driver` in
state Error is an early test submitted before any batch views existed.

![Applications in the Spark history server](screenshots/spark_applications.png)

## Reproduce

The commands are in the [main README](../../README.md#run-on-a-kubernetes-cluster):
`k8s/cluster.sh up`, `k8s/benchmark.sh`, `benchmarks/report.py`, `k8s/hdfs.sh up`,
`k8s/hdfs-demo.sh`, `k8s/cassandra.sh up`, `k8s/mode.sh` and `k8s/stream-demo.sh` with the options
described there.

## Before and after optimisation

Each variant ran twice unmeasured and then five timed times. The figure is the median. Results go
to Spark's `noop` sink, so the whole query is computed and nothing is collected. All with 2 executors.

| # | Query | Before | s | After | s | Speed-up |
|---|---|---|---|---|---|---|
| 1 | Aggregate one year (2023) by airline | CSV, 715 MB | 4.42 | Parquet, 84 MB | 0.55 | **8.0x** |
| 2 | One month out of 2015-2024, by airport | unpartitioned | 0.79 | partitioned by year and month | 3.38 | **0.23x (slower)** |
| 3 | Delays of 2022-2024 against the route average | sort-merge join | 6.01 | broadcast join | 1.53 | **3.9x** |
| 4 | Five aggregations over 2022-2024 | read each time | 3.13 | cached once | 8.58 | **0.36x (slower)** |
| 5 | Route view over the whole history | 200 shuffle partitions, AQE off | 3.61 | adaptive query execution | 3.07 | 1.2x |

![Medians before and after, and scaling](benchmarks.png)

All runs: [benchmark_runs.csv](benchmark_runs.csv). Medians:
[benchmark_comparisons.csv](benchmark_comparisons.csv).

### 1. File format

Parquet is 8.5 times smaller here, and the query reads only the columns it needs. CSV has to be
read and parsed in full.

### 2. Partitioning made this query slower

The same query was split into listing the files and running on files already listed
([benchmark_diagnosis.csv](benchmark_diagnosis.csv)):

| Seconds | Unpartitioned | By year and month |
|---|---|---|
| Listing the files | 0.26 | 3.16 |
| Query on listed files | 0.47 | 0.15 |

Partition pruning works: the plan has `PartitionFilters` on year and month, and the query itself is
about 3 times faster. Finding the files costs far more than that saves, with 120 monthly partitions
against 22 files. The likely reason the listing is so slow is that these copies are on a Windows
folder mounted into the nodes. We repeated the test on HDFS [below](#batch-measurements-on-hdfs):
there partitioning is faster, which supports that explanation. Plans:
[before](evidence/plan_partition_pruning_before_unpartitioned.txt),
[after](evidence/plan_partition_pruning_after_by_year_and_month.txt).

### 3. Broadcast join

The flights side has 20,656,085 rows and the route table 7,559. The sort-merge join shuffles and
sorts both (100.2 MiB of shuffle written for the flights side). The broadcast join sends the small
table (2.2 MiB in memory) to the executors and leaves the flights where they are.

The "before" variant turns off both automatic broadcasting and adaptive query execution, so the
speed-up is that of the whole change in settings.

Plans as text: [sort-merge](evidence/plan_join_before_sort-merge_join.txt),
[broadcast](evidence/plan_join_after_broadcast_join.txt). In the web UI:
[sort-merge](screenshots/plan_sort_merge_join.png), [broadcast](screenshots/plan_broadcast_join.png).

### 4. Caching did not pay off

| | Seconds |
|---|---|
| Five queries, reading Parquet each time | 3.13 |
| Building the cache | 6.68 |
| Five queries from the cache already built | 3.27 |
| Build and five queries ("cached once") | 8.58 |

Even with the cache already built, the five queries were no faster than reading Parquet again, so
more queries would not recover the cost of building it. Each executor had 434 MiB of storage memory;
we did not measure how much of the cache spilled to disk.

### 5. Adaptive query execution

AQE merges the 200 mostly tiny shuffle partitions. The gain is small: the five runs took
3.27-3.87 s before and 2.99-3.10 s after.

## Scaling

The daily batch view over the whole history (236.2 million flights, October 1987 to September 2026):

| Executors (2 cores each) | Median s | Fastest-slowest | Speed-up | Whole job s |
|---|---|---|---|---|
| 1 | 8.45 | 8.24-9.24 | 1.00 | 93 |
| 2 | 6.11 | 5.29-6.27 | 1.38 | 70 |
| 3 | 5.15 | 4.45-5.88 | 1.64 | 81 |

Three executors give 1.64 times the speed of one, well short of 3. All of them share one 6-core
machine. "Whole job" includes starting the pods, a row count and the warm-up runs; we did not look
into why it is longer with three executors than with two. The ranges for two and three executors
overlap. In an [earlier run](evidence/benchmark_first_run.jsonl) with only three timed runs, three
executors were not faster than two (6.04 s against 5.48 s).

![Three executors on two workers](screenshots/scaling_executors.png)

Job times ([evidence/benchmark_jobs.txt](evidence/benchmark_jobs.txt)): preparing the benchmark
copies 232 s, the optimisation suite 419 s ([its Spark jobs](screenshots/bench_jobs.png)), and the
batch layer (`serving/local_serving.py`, 3 executors) 48 s.

## Streaming on the cluster

One week of real flights, 15-21 July 2024 (it includes the CrowdStrike IT outage of 19 July), was
replayed into Kafka with 2% of the messages sent twice. `streaming/window_stats.py` then processed
the topic with 2 executors, at most 10,000 messages per micro-batch. While it worked, one executor
pod was deleted.

| | |
|---|---|
| Flights replayed | 145,318 |
| Messages sent | 148,140 in 16.4 s (9,059 per second) |
| Stream job, start to finish | 108 s |

| Query | Micro-batches with data | Median rows/s | Median batch | Longest batch | Repeats removed | Dropped as late |
|---|---|---|---|---|---|---|
| Airport, 1 h tumbling | 15 | 2,449 | 4.0 s | 14.7 s | 2,822 | 0 |
| Airline, 3 h sliding by 1 h | 15 | 2,556 | 3.9 s | 15.1 s | 2,896 | 0 |

The longest batch of each query is its first one. The topic was filled before the job started, so
the rows per second are how fast the job worked through a backlog with these settings. That is well
below the 9,059 messages per second of the replay: this configuration would fall behind a stream
that stayed at that rate. Every micro-batch: [evidence/stream_progress.jsonl](evidence/stream_progress.jsonl);
job log: [evidence/stream_jobs.txt](evidence/stream_jobs.txt).

![The two streaming queries](screenshots/stream_queries.png)

Statistics page of the airline query: [stream_statistics.png](screenshots/stream_statistics.png).
Its "watermark gap" is large because the replayed events are from 2024.

### Check against batch

`streaming/verify.py` computes the same windows in one batch job from the same flights and compares
them one by one ([evidence/verification.json](evidence/verification.json)):

| | Windows | Different | Batch flights | Stream flights | Over-counted windows |
|---|---|---|---|---|---|
| Airport | 22,230 | 0 | 145,318 | 145,318 | 0 |
| Airline (each flight is in 3 windows) | 2,555 | 0 | 435,954 | 435,954 | 0 |

### Losing an executor

Executor 1 was deleted during the run; Spark replaced it with executor 3, and the job finished with
the results above. The web UI shows executor 1 removed at 09:57:02 and executor 3 added at 09:57:06
(local time). Pod listings: [evidence/executor_failure.txt](evidence/executor_failure.txt).

![Executors after the failure](screenshots/stream_executors_after_failure.png)

The airport query's batch running just after the removal took 11.2 s, against about 4 s typically.
The airline query's progress figures are inflated by one batch: the one running at the time of the
removal reports 16,431 input rows instead of about 10,000. That gives 154,573 input rows and 2,896
repeats removed, against 148,141 messages (including the end marker) and 2,822 repeats sent. Rerun
tasks being counted twice would explain this, but we did not confirm it. The airline windows
themselves match the batch result exactly.

### Dashboard

The Stream tab on this run's output: window charts for one airport, alerts for airport hours far
above their usual level, and the micro-batch figures.

![Stream tab of the dashboard](screenshots/dashboard_stream.png)

## Late and repeated messages

These scenarios ran earlier in a single Docker container with local Spark, **not on the cluster**,
on the flights of 19-20 July 2024 (40,637 flights, 6,396 airport windows). The watermark was 30
minutes. They compare airport windows only.

| Scenario | Result | File |
|---|---|---|
| One run, nothing added | 0 windows differ | [verification](evidence/local_streaming/verification_single_run.json) |
| 5% of messages sent twice | 2,018 repeats removed, 0 windows differ | [verification](evidence/local_streaming/verification_duplicates.json) |
| Job killed after 6 batches, restarted from its checkpoint | 0 windows differ | [verification](evidence/local_streaming/verification_restart.json) |
| 2% of messages (about 800) 360 minutes late | 600 dropped by the watermark, exactly the 600 flights missing, the other late ones still counted; 502 windows differ, none over-counted | [verification](evidence/local_streaming/verification_late.json) |

With messages only 90 minutes late, nothing was dropped in an earlier try (its output was not
kept), although the watermark is 30 minutes. Spark filters late rows using the watermark of the
previous batch, and in these runs a micro-batch of 3,000 messages covered about 2.5 to 3 hours of
event time. The watermark is therefore the least delay that is tolerated, not a sharp limit. In the
cluster run above, with 10,000 messages per batch, a batch covered even more event time.

## HDFS

`bash k8s/hdfs.sh up` starts HDFS and copies the master dataset into it. Spark, the replay and the
checks then read `hdfs://namenode-0.namenode.aero.svc.cluster.local:8020/history`.

| | |
|---|---|
| Files | 468 monthly Parquet files, 1.69 GiB, each one block of the 128 MB block size |
| Block copies | 468 blocks for the flights, 2 copies each. Average block replication 2.0 |
| Copy into HDFS | 24 s, from a worker's disk |
| Streaming checkpoint | Also in HDFS (`/checkpoints/stream`: 53 folders, 614 files, 13.7 MB) |

Executors are pods with their own addresses, so Spark does not place tasks next to the DataNode that
holds a block: every read crosses the pod network. We did not measure the cost of that apart from the
numbers below, which are a little slower than the same queries on local disk.

![The three DataNodes in the NameNode web UI](screenshots/hdfs_datanodes.png)

The Blocks column also counts the benchmark copies in `/work/bench`. The files of the history, each
with replication 2: [screenshot](screenshots/hdfs_files.png).

### Losing a DataNode

`bash k8s/hdfs-demo.sh` removes `datanode-2` and reads the whole history three times, each time
comparing the MD5 of all 468 files with the MD5 of the original files on disk
([evidence/hdfs_datanode_failure.txt](evidence/hdfs_datanode_failure.txt)):

| Step | Result |
|---|---|
| Before | Reads all 1.81 GB in 8 s. MD5 is the same as the original files |
| `datanode-2` removed, NameNode not told yet | Still reads everything, MD5 the same. It took 69 s: the client waits 60 s for the connection to the dead node to time out, then uses the other copy |
| NameNode declares the node dead | 2 live and 1 dead DataNode. **552 of 936 blocks (59%)** have one copy, average replication 1.41. `fsck` still says HEALTHY, because every block has a copy |
| HDFS makes the lost copies again on the two live nodes | Done after 187 s: 0 under-replicated blocks, replication 2.0. Reads in 10 s, MD5 the same |
| `datanode-2` started again | 3 live DataNodes, HEALTHY |

The heartbeat settings are shortened so this fits in a few minutes (a node is declared dead after
50 s instead of about 10 minutes; see `k8s/hdfs.yaml`). The NameNode is a single point of failure
here: losing it would stop the filesystem, and we did not test that.

### Batch measurements on HDFS

The same suites as above, with the dataset and the benchmark copies in HDFS, 2 executors, 5 timed
runs ([hdfs/benchmark_runs.csv](hdfs/benchmark_runs.csv),
[evidence/hdfs_benchmark_results.jsonl](evidence/hdfs_benchmark_results.jsonl)). The "disk" columns
are the measurements above.

| # | Query | Before | s | After | s | Speed-up | Disk run |
|---|---|---|---|---|---|---|---|
| 1 | One year by airline | CSV | 3.34 | Parquet | 0.72 | 4.6x | 8.0x |
| 2 | One month out of 2015-2024 | unpartitioned | 0.61 | partitioned | 0.42 | **1.45x** | 0.23x (slower) |
| 3 | Join with the route table | sort-merge | 8.97 | broadcast | 2.37 | 3.8x | 3.9x |
| 4 | Five aggregations | read each time | 6.30 | cached once | 8.88 | 0.71x (slower) | 0.36x (slower) |
| 5 | Route view shuffle | 200 partitions, no AQE | 6.73 | adaptive | 6.35 | 1.06x | 1.2x |
| 6 | Whole history by airline | 468 monthly files | 6.23 | 14 merged files | 4.62 | **1.35x** | - |

![HDFS medians before and after, and scaling](hdfs/benchmarks.png)

* **Partitioning is faster on HDFS.** Listing the partitioned copy still costs more (0.19 s against
  0.06 s) but the query is faster (0.15 s against 0.26 s), and the total goes from slower to faster.
  The earlier result, on a folder mounted from Windows, came from that folder's slow file listing, not
  from partitioning. The storage is what differs between the two runs, but we did not isolate it
  further.
* **Caching is slower here too**, for the reason given in point 4 above.
* **Scaling:** the daily view over the whole history took 10.2 s with 1 executor and 7.64 s with 2
  (1.34x), against 8.45 s and 6.11 s on local disk. The batch layer with 3 executors took 58 s,
  against 48 s on disk.

### Small files

The history is 468 monthly files of 1.2-7.1 MB, far below the 128 MB block size. Each file is its own
block, so the NameNode tracks 468 blocks with an average size of 3.9 MB. The history merged into
14 files (`coalesce`, same rows, same zstd compression) has 15 files and 22 blocks averaging 90 MB
([evidence/hdfs_small_files_blocks.txt](evidence/hdfs_small_files_blocks.txt)):

| | 468 monthly files | 14 merged files |
|---|---|---|
| Listing the folder | 0.24 s | 0.06 s (4x) |
| Aggregate the whole history by airline | 6.23 s | 4.62 s (1.35x) |
| Blocks the NameNode tracks | 468 | 22 |
| Size | 1.69 GiB | 1.85 GiB |

The query gains little because Spark already packs small files into partitions; the larger cost of
small files is metadata and listing. The first attempt wrote the merged copy with Spark's default
compression (snappy) and was 2.3 GB; it gave 6.41 s against 4.71 s, but the two sides were not
comparable, so we compressed with zstd and ran it again
([evidence/hdfs_benchmark_first_run.jsonl](evidence/hdfs_benchmark_first_run.jsonl)). The merged
files are still 10% larger than the originals; we did not look into why.

### Streaming from HDFS

`HDFS=1 bash k8s/stream-demo.sh` replays from HDFS and keeps the checkpoint there. Result: 0 of 22,230
airport windows and 0 of 2,555 airline windows differ from the batch computation, also with an
executor deleted. The stream job took 170 s and the check 56 s, against 121 s and 48 s on local disk
with one Kafka broker. We did not find out how much of that is HDFS and how much is memory pressure
([Memory](#memory)).

## Kafka with three brokers

Three brokers, one per node, all in the controller quorum. Topic `aviation.replay` has 3 partitions,
replication factor 3 and `min.insync.replicas=2`: a write is accepted only while two copies are in
sync. The replay producer uses `acks=all` and an idempotent producer, and raises an error if Kafka
refuses a message, so a run cannot end quietly with a gap.

`KILL_BROKER=1 bash k8s/stream-demo.sh` kills `kafka-2` (immediately, without a clean shutdown) after
40,000 messages. The replay is limited to 3,000 messages per second so the failure lands in the
middle of it. Run of 7 December
([evidence/kafka_broker_failure.txt](evidence/kafka_broker_failure.txt)):

Each cell is the leader, then the brokers in sync in brackets. `kafka-2` is broker 3.

| Partition | Before | After the kill | After the broker came back |
|---|---|---|---|
| 0 | 3 (3, 1, 2) | **1** (1, 2): the leader moved | 1 (1, 2, 3) |
| 1 | 1 (1, 2, 3) | 1 (1, 2) | 1 (1, 2, 3) |
| 2 | 2 (2, 3, 1) | 2 (2, 1) | 2 (2, 1, 3) |

The producer logged `NotLeaderForPartition`, refreshed its metadata and kept sending. It sent
148,140 messages and the end marker, and **the topic holds exactly 148,141**: none lost, none added by
the retries. The same happened on 4 December, when the dead broker led partition 2
([evidence/hdfs_kafka_run.txt](evidence/hdfs_kafka_run.txt)). Both runs end with 0 differing windows
against batch.

What this does not show: the brokers share one machine, so a machine failure would take all three;
and we measured the rate of one unthrottled producer only on a single broker (8,700-11,000 messages
per second), not on three.

## Cassandra

Cassandra holds the results of the streaming job, so the dashboard reads them by key instead of
scanning files. `bash k8s/cassandra.sh up` creates the keyspace and tables of
[streaming/cassandra_schema.cql](../../streaming/cassandra_schema.cql); the job writes to them with
`--cassandra`.

| Table | Partition key | Clustering | Question it answers |
|---|---|---|---|
| `airport_windows` | `origin` | `window_start` descending | The latest windows of one airport |
| `airline_windows` | `airline` | `window_start` descending | The latest windows of one airline |
| `alerts` | `origin` | `window_start` descending | The alerts of one airport |

Each table is shaped by the query it serves, and there is no join. A window has the same primary key
every time it is computed, so writing it again replaces it: a micro-batch that Spark runs again after
an executor was lost leaves no duplicates. After the run of 7 December the tables hold 22,230 airport
windows, 2,555 airline windows and 2,024 alerts ([evidence/cassandra_queries.txt](evidence/cassandra_queries.txt)).

`streaming/verify.py --cassandra` reads the tables back and compares them with the batch computation:
**0 of 22,230 airport windows and 0 of 2,555 airline windows differ**, with a Kafka broker and an
executor killed during the run ([evidence/verification_cassandra_run.json](evidence/verification_cassandra_run.json)).
The whole run took 376 s (topic 13 s, replay with the broker failure 63 s, windows 169 s, check 131 s).

The Stream tab then shows the latest windows of the chosen airport, read from one partition in
3-6 ms as measured by the dashboard:

![Stream tab with the serving store](screenshots/dashboard_stream_cassandra.png)

**Limits.** Cassandra has one node and replication factor 1. This shows the data model, partition
keys and idempotent writes. Replication, consistency levels and the CAP trade-off need several nodes;
they are measured separately on three nodes, outside this cluster, in [docs/cap](../cap/README.md).

## Elasticsearch and Kibana

A second serving store for the same windows, for Kibana: `streaming/window_stats.py --elasticsearch
host:port` writes airport windows, airline windows and alerts to the indices `aero-airport-windows`,
`aero-airline-windows` and `aero-alerts` (and `ml/score_stream.py` writes `aero-delay-predictions`). Each
document's id is its key (airport or airline and window start), and writes are upserts, so a micro-batch
written again replaces its documents. The replay's end marker (`ZZZ`) is left out of the indices.

**Checked on one machine, not on the cluster.** On 10 December Elasticsearch 8.19.25 and Kibana ran from
`elasticsearch/docker-compose.yml`; Spark ran locally with the connector, reading the flights of 19 July
2024 from files instead of Kafka ([evidence/elasticsearch_local_check.txt](evidence/elasticsearch_local_check.txt)):

| | Airport windows | Airline windows | Alerts |
|---|---|---|---|
| Documents after the first run | 3,309 | 468 | 553 |
| After the same flights again, new checkpoint | 3,309 | 468 | 553 |
| Windows in the Parquet output | 3,309 | 468 | 553 |
| Differ from the batch computation | 0 | 0 | |

`bash elasticsearch/setup.sh` loads the index templates and imports the dashboard (4 data views, 5 charts).
A headless browser opened it and every chart rendered; with the airport control on ATL:

![Kibana dashboard, ATL on 19 July 2024](screenshots/kibana_dashboard.png)

The prediction chart is empty in this screenshot: no delay model had scored the stream yet. Times are each
airport's local clock, as in the rest of the speed layer (`setup.sh` sets Kibana to show UTC, which is how
they are labelled).

Not yet run: `bash k8s/mode.sh elk` and `ELASTIC=1 bash k8s/stream-demo.sh` on the kind cluster
(`k8s/elk.yaml`, Kibana on http://localhost:5601 through kind's port mapping, or `aero-control-plane:30601` from the kind network),
and `streaming/verify.py --elasticsearch` inside the cluster. Elasticsearch has one node and no replica:
like Cassandra here, it shows the data model and idempotent writes, not replication.

## Memory

All of this runs in a 7.66 GB Docker VM on a machine with 15.8 GB. Memory, not CPU, decided what we
could run at once. The VM's available memory was sampled every 5 s during each run:

| Run | Lowest available | Most swap used | Stream job | Check |
|---|---|---|---|---|
| Local disk, 1 Kafka broker (4 Dec, not sampled) | - | - | 121 s | 48 s |
| HDFS, 1 Kafka broker | 776 MB | 1,133 MB | 170 s | 56 s |
| HDFS, 3 Kafka brokers, broker killed | 654 MB | 1,283 MB | 191 s | 158 s |
| HDFS benchmarks | 1,074 MB | 1,224 MB | - | - |
| **HDFS, 3 brokers and Cassandra together** | **324 MB** | 1,404 MB | 443 s | not finished |
| Cassandra, 3 brokers, no HDFS | 429 MB | 1,387 MB | 168 s | 131 s |

With HDFS, three brokers and Cassandra all running, the Kubernetes API server stopped answering and
then the Docker engine itself did not answer for more than ten minutes, including the containers of
other projects on the machine. That run was abandoned. We therefore run **one of HDFS or Cassandra
at a time**: `bash k8s/mode.sh hdfs` or `bash k8s/mode.sh serving`. The blocks and the tables stay on
the nodes' disks while a service is stopped. Even the working combinations swap, so their timings
are slower than they would be with more memory.

## What this setup does not show

* Separate machines: no network between nodes, no machine failures, no real data locality.
* A highly available NameNode or Kafka controller quorum beyond a pod failure.
* Cassandra replication and consistency on this cluster (measured apart, see [docs/cap](../cap/README.md)).
* Elasticsearch and Kibana on the cluster: they were checked with Docker Compose on one machine only.
* A cloud deployment. The Google Cloud scripts in the repository have not been run on a real project.
