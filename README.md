# AERO: Air Traffic Exploration & Real-time Orchestration

A lambda-architecture pipeline for US domestic flights: 236.2 million flights from October 1987
to September 2026. The batch layer holds the months up to June 2026; the last three months are
replayed through Kafka as the stream of a Spark Structured Streaming speed layer; a serving layer
joins the two.

## Architecture

```mermaid
flowchart LR
    BTS["BTS monthly files<br/>(1990-1999: Harvard Dataverse)"]
    HOLD["BTS months after the master<br/>(2026-07 to 2026-09)"]
    API["AviationStack API"]
    FAA["FAA NAS Status"]

    subgraph batch["Batch layer"]
        MASTER[("Master dataset<br/>Parquet / BigQuery flights_raw")]
        VIEWS["batch_daily, batch_route,<br/>batch_airport"]
    end

    subgraph speed["Speed layer"]
        KAFKA[["Kafka"]]
        RAW["spark_consumer.py<br/>raw US domestic events"]
        WIN["window_stats.py<br/>watermark, windows, alerts"]
    end

    SERVE["Serving views<br/>serving_daily, serving_live_flights"]
    ML["Analysis, anomaly days,<br/>delay model"]
    UI["Streamlit dashboard"]

    BTS -- ingest_history.py --> MASTER --> VIEWS --> SERVE
    API -- kafka_producer.py --> KAFKA
    HOLD -- "replay.py (x1440)" --> KAFKA
    FAA -- faa_poller.py --> KAFKA
    KAFKA --> RAW --> SERVE
    KAFKA --> WIN
    VIEWS -- "usual rates per airport" --> WIN
    MASTER --> ML
    SERVE --> UI
    WIN --> UI
    ML --> UI
```

| Layer | What it does | Code |
|---|---|---|
| Batch | Keeps the full history and recomputes the batch views; new months are added monthly | `batch/`, `us_bearu_monthly/`, `flow/` |
| Speed | Replayed BTS flights through Kafka into windowed statistics; the API into BigQuery (`spark_consumer.py`) is the cloud variant, never run | `streaming/`, `aviation_stack/` |
| Serving | Views defined once in SQL, for BigQuery and Spark | `us_bearu_monthly/app/sql/`, `serving/` |
| Analysis | Charts over the whole history, abnormal cancellation days, arrival delay prediction | `analytics/`, `ml/` |
| Presentation | Dashboard with the tabs Overview, Live, Stream, History, Abnormal days, Delay prediction | `dashboard/` |
| Storage | HDFS for the history and the stream checkpoint, Cassandra for the stream's results | `k8s/hdfs*.yaml`, `streaming/cassandra_schema.cql` |
| Infrastructure | Local Kubernetes cluster, Google Cloud scripts, CI | `k8s/`, `setup/`, `.github/` |

How the layers fit together, and the rules of the serving layer: [docs/lambda_pipeline.md](docs/lambda_pipeline.md).

## Data

| Source | Content |
|---|---|
| [BTS On-Time Performance](https://www.transtats.bts.gov/) | One row per scheduled flight: date, airline, flight number, airports, scheduled and actual times, delays, cancellations, causes |
| [Harvard Dataverse, doi:10.7910/DVN/HG7NV7](https://doi.org/10.7910/DVN/HG7NV7) | The same table for 1990-1999, which BTS no longer serves |
| [AviationStack](https://aviationstack.com/) | Live flight states as JSON (free plan: 100 requests a month). Wired (`aero_api_poll`), not run: the project has no key |
| [FAA NAS Status](https://nasstatus.faa.gov/) | Ground delay programs, ground stops and closures in force now, as XML (no key). Polled into `aviation.faa`; no job reads it yet |

## Run on a Kubernetes cluster

Needs Docker (about 12 GB of memory), `kubectl`, [kind](https://kind.sigs.k8s.io/) and Python 3.10.
The commands work in Linux, macOS and Git Bash on Windows.

```mermaid
flowchart LR
    subgraph cluster["kind cluster: 1 control plane, 3 workers (one zone each)"]
        K[["Kafka<br/>3 brokers, one per zone, 3 copies"]]
        S["Spark on Kubernetes<br/>replay, window_stats, verify"]
        H[("HDFS<br/>1 NameNode, 3 DataNodes")]
        C[("Cassandra<br/>serving store")]
        A["Airflow<br/>replay, API poll, batch cycle, BTS monthly"]
        F["faa-poller<br/>every 300 s"]
    end
    A -- starts job pods --> S
    D["Streamlit dashboard"]
    S -- reads history, keeps checkpoint --> H
    S -- replay --> K --> S
    F -- aviation.faa --> K
    S -- upserts windows --> C
    C -- one partition per question --> D
    S -- Parquet --> D
```

In a Docker VM of 8 GB (the Windows machine of `docs/cluster/`) HDFS and Cassandra did not fit
together with Kafka and Spark, so one runs at a time: `bash k8s/mode.sh hdfs` or `bash k8s/mode.sh serving`.

```bash
# 1. The master dataset up to June 2026 and the held-out months July-September 2026 that the replay
#    sends (about 8 GB of downloads, 1.69 GiB as Parquet); --end defaults to 2024-12
uv sync
uv run python -m batch.ingest_history --output out/history --end 2026-06
uv run python -m batch.ingest_history --output out/holdout --start 2026-07 --end 2026-09

# 2. A cluster with one control plane and three workers; creates the Kafka topics of k8s/topics.sh
#    (the brokers create none on their own). The third argument is the holdout folder (/data/holdout).
bash k8s/cluster.sh up out/history out/cluster out/holdout
bash k8s/topics.sh describe                              # partitions, replicas, in-sync copies
bash k8s/cluster.sh doctor     # after a reboot of this machine: inotify limits, crashing system pods
bash k8s/cluster.sh clock      # doctor says when: the host clock was ahead and went back (TLS "not yet valid")

# 3. Batch measurements, then the batch layer
bash k8s/benchmark.sh
uv run python -m benchmarks.report --results out/cluster/bench/results.jsonl --output docs/cluster

# 4. The speed layer: replay a week into Kafka, compute windows, check them, lose an executor
#    (the Stream tab of a dashboard with AERO_STREAM on the shared folder shows each step as it runs)
KILL_EXECUTOR=1 bash k8s/stream-demo.sh
KILL_BROKER=1 KILL_EXECUTOR=1 bash k8s/stream-demo.sh    # also kill a Kafka broker during the replay

# 4b. The speed layer as a long-running app, fed by a paced replay of held-out days (x1440: one day
#     per minute); the same as the aero_replay DAG. The stream-demo.sh runs above use master days
#     and are pipeline tests, not speed days
bash k8s/demo.sh start        # stop: delete it; reset: stop, recreate the topic, clear output, checkpoints and boundary, start
kubectl --context kind-aero -n aero exec deploy/spark-client -- python3 -m streaming.replay --master /data/holdout \
    --bootstrap kafka:9092 --start 2026-07-01 --end 2026-07-03 --speed 1440 --progress /shared/stream/replay.json
kubectl --context kind-aero -n aero exec deploy/spark-client -- python3 -m streaming.lag \
    --checkpoint /shared/stream/checkpoint --bootstrap kafka:9092    # messages not yet read, per partition

# 4c. Kafka experiments; each writes JSON lines to docs/results/kafka/ (stop the demo apps first)
bash benchmarks/kafka/throughput.sh 200000 3      # E1: partitions x acks x compression, real replay messages
uv run python -m benchmarks.kafka.summary docs/results/kafka/e1_throughput.jsonl
bash benchmarks/kafka/worker_loss.sh              # E2: a worker killed during a x1440 replay; E2b: min ISR 3
bash benchmarks/kafka/quorum_loss.sh              # E3: two workers frozen, the controller quorum lost
bash benchmarks/kafka/rolling_restart.sh          # E10: the brokers restarted one by one while acks=all writes go on

# 4d. Airflow 3.2 (LocalExecutor, PostgreSQL); every job runs as a pod of the Spark image in namespace aero.
#     DAGs come from airflow/dags/ of this checkout, but the jobs run the code baked into the image:
#     after switching branch, `bash k8s/cluster.sh image`. UI: http://127.0.0.1:8080, user admin
bash k8s/airflow.sh up        # password: bash k8s/airflow.sh password; status; down
kubectl --context kind-aero -n airflow exec statefulset/airflow-scheduler -c scheduler -- airflow dags trigger \
    aero_replay --conf '{"end": "2026-07-02"}'   # a retry resumes after the last closed day, skipping what the topic holds
#     aero_replay sends the holdout (/data/holdout) from 2026-07-01 at x1440 unless the conf says otherwise
#     aero_api_poll (every 8 h) needs AVIATIONSTACK_API_KEY in aviation_stack/.env before `up`;
#     aero_batch_cycle (every 30 min) moves the batch/speed boundary, never to a day up to the master's last
#     (Param master_end, 2026-06-30); both start paused
#     aero_bts_monthly (the 28th, paused) downloads new BTS months into /shared/bts, from Param start to two
#     months back; months already there are skipped, months BTS has not published yet are logged

# 4e. FAA NAS Status (current ground delay programs, closures, ...; no key) into Kafka aviation.faa,
#     polled every 300 s: each item once, when it first appears, and a snapshot of the items in force
#     whenever the FAA's Update_Time changes (every few minutes, even with nothing new)
kubectl --context kind-aero apply -f k8s/faa-poller.yaml     # stop: kubectl ... delete -f k8s/faa-poller.yaml

# 4f. The web UIs: Airflow, Kafka UI, the running Spark app, Spark history, HDFS NameNode, dashboard.
#     Lists which answer, their address on this machine (read from the cluster's port mapping) and how
#     to start the others. `open` starts Kafka UI (k8s/kafka-ui.yaml, 0 replicas until then) or a
#     port-forward to the running Spark driver, then opens the browser; `close` stops them again.
#     Kafka UI is read-only. Spark keeps its Kafka offsets in the checkpoint, not in a consumer group,
#     so the stream's lag is not shown there: use streaming.lag (4b).
bash k8s/ui.sh                # open kafka spark; close kafka spark

# 5a. HDFS mode: the history and the checkpoint in HDFS, and a DataNode lost on purpose
bash k8s/hdfs.sh up
HDFS=1 KILL_BROKER=1 KILL_EXECUTOR=1 bash k8s/stream-demo.sh
bash k8s/hdfs-demo.sh
HDFS=1 bash k8s/benchmark.sh                             # the batch measurements on HDFS

# 5b. Serving mode: the results in Cassandra, read by the dashboard
bash k8s/mode.sh serving      # stops HDFS (its data stays), starts Cassandra
bash k8s/cassandra.sh up
CASSANDRA=1 KILL_BROKER=1 KILL_EXECUTOR=1 bash k8s/stream-demo.sh

# Spark web UI of every application: http://localhost:18080 (a node port; no port-forward needed)

bash k8s/cluster.sh down
```

To show the Cassandra results in the dashboard, run it on the cluster's Docker network:

```bash
docker run --network kind -p 8501:8501 -v "$PWD/out:/out" \
    -e AERO_STREAM=/out/cluster/stream -e AERO_CASSANDRA=aero-control-plane:30942 aero-dashboard
```

Measured results and screenshots: [docs/cluster/](docs/cluster/README.md).

## Run without a cluster

Needs Java 17 and Linux, macOS or WSL (Spark does not write files on plain Windows).

```bash
uv sync
docker compose -f aviation_stack/docker-compose.yml up -d     # Zookeeper, Kafka, Kafdrop

# Batch and serving views
uv run python -m serving.local_serving --master out/history --speed out/aviation_flights_us --output out/serving

# Windowed statistics over replayed flights
uv run python -m streaming.replay --master out/history --start 2024-07-19 --end 2024-07-20 \
    --duplicate-fraction 0.02
PYSPARK_SUBMIT_ARGS="--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4 pyspark-shell" \
    uv run python -m streaming.window_stats --output out/stream \
    --baseline out/serving/batch_route --available-now
uv run python -m streaming.verify --master out/history --start 2024-07-19 --end 2024-07-20 --output out/stream

# Analysis and models
uv run python -m analytics.run_local --master out/history --end-year 2024 --output out/analytics
uv run python -m ml.anomaly_days --master out/history --end-year 2024 --output out/anomaly
PYSPARK_SUBMIT_ARGS="--driver-memory 5g pyspark-shell" \
    uv run python -m ml.delay_prediction --master out/history --output out/delay_model

# Dashboard on http://localhost:8501
docker build -t aero-dashboard dashboard
docker run -p 8501:8501 -v "$PWD/out:/out" \
    -e AERO_SERVING=/out/serving -e AERO_STREAM=/out/stream -e AERO_ANALYTICS=/out/analytics \
    -e AERO_ANOMALY=/out/anomaly -e AERO_MODEL=/out/delay_model aero-dashboard
```

## Live data and Google Cloud

Copy `aviation_stack/.env.example` to `aviation_stack/.env` and add an AviationStack key.
Deploying the API to Cloud Run and the speed layer to a VM is described in
[docs/lambda_pipeline.md](docs/lambda_pipeline.md#deploying-to-google-cloud).
Those steps have only been checked locally.

## Tests

```bash
uv sync
uv run pytest        # needs Java 17
```

They cover ingestion, the serving SQL, the streaming job (late and repeated messages), what is
written to Cassandra, the monthly API with stand-ins for Google Cloud, the dashboard, the Looker
Studio export and the two models. `uv.lock` pins every version. Lint:

```bash
uv run ruff check .
shellcheck -S warning $(git ls-files '*.sh')
```

GitHub Actions runs the tests and both linters on every push (`.github/workflows/tests.yml`).
The Google Cloud deployment (`.github/workflows/deploy.yml`) only runs when started by hand.

## Looker Studio report

`python -m looker.export` turns the results into flat tables for a Google Sheet that Looker Studio
reads, with no BigQuery and no billing. Steps and chart layout: [looker/README.md](looker/README.md).

## Results

* Analysis of 1987-2024, abnormal days and the delay model: [docs/results/](docs/results/results_chapter_preview.pdf)
* Cluster measurements, failure tests of Kafka, HDFS and Spark, and the Cassandra serving store:
  [docs/cluster/](docs/cluster/README.md)

`report.pdf` and `slides.pdf` describe an earlier version of the project.

## License

See [LICENSE](LICENSE).
