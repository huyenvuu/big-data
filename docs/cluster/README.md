# Cluster measurements

Batch optimisations, scaling and the streaming job, measured on a Kubernetes cluster on
4 December 2026.

**Scope.** The cluster is a local [kind](https://kind.sigs.k8s.io/) cluster: its three nodes are
containers on one physical machine, not a cloud service or separate servers. Spark runs on it in
cluster deploy mode, with the driver and executors as pods. The timings compare configurations on
this machine; they do not predict the speed of another one, and the scaling figures say nothing
about network or disk limits between real servers.

## The cluster

| | |
|---|---|
| Machine | Intel i5-12400F (6 cores, 12 threads), 15.8 GB RAM, Windows 11 |
| Docker 29.6.1 | 12 CPUs and 7.66 GB of memory |
| Kubernetes | v1.32.0 with kind v0.26.0: one control plane, two workers |
| Spark | 3.5.4; executors with 2 cores and 1 GB heap, driver 1 GB |
| Kafka | 3.7.1 in KRaft mode, one broker, 3 partitions; stopped during the batch measurements |
| Storage | The master dataset is copied to each worker's disk. Benchmark copies, results and Spark event logs are in a Windows folder mounted into the nodes |

Node and pod listing: [evidence/cluster.txt](evidence/cluster.txt). The pod `smoke-driver` in
state Error is an early test submitted before any batch views existed.

![Applications in the Spark history server](screenshots/spark_applications.png)

## Reproduce

The commands are in the [main README](../../README.md#run-on-a-kubernetes-cluster):
`k8s/cluster.sh up`, `k8s/benchmark.sh`, `benchmarks/report.py` and
`KILL_EXECUTOR=1 bash k8s/stream-demo.sh`.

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
folder mounted into the nodes; we did not repeat the test on other storage. Plans:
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
