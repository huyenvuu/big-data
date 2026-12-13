# AERO: Air Traffic Exploration & Real-time Orchestration

A lambda-architecture pipeline for US domestic flights: 236.2 million flights from October 1987
to September 2026 in the batch layer, a Kafka and Spark Structured Streaming speed layer, and a
serving layer that joins the two.

## Architecture

```mermaid
flowchart LR
    BTS["BTS monthly files<br/>(1990-1999: Harvard Dataverse)"]
    API["AviationStack API"]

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
    MASTER -- "replay.py (demo, load tests)" --> KAFKA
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
| Speed | Live flights from the API into BigQuery; windowed statistics on the stream; the delay probability of each flight in the stream | `aviation_stack/`, `streaming/`, `ml/score_stream.py` |
| Serving | Views defined once in SQL, for BigQuery and Spark | `us_bearu_monthly/app/sql/`, `serving/` |
| Analysis | Charts over the whole history, abnormal cancellation days, arrival delay prediction; model versions kept in a registry | `analytics/`, `ml/` |
| Presentation | Streamlit dashboard with the tabs Overview, Live flights, Replayed flights, History, Unusual days, Delay prediction; Kibana dashboard over the stream's results | `dashboard/`, `elasticsearch/kibana/` |
| Storage | HDFS for the history and the stream checkpoint; Cassandra and Elasticsearch for the stream's results | `k8s/hdfs*.yaml`, `streaming/cassandra_schema.cql`, `elasticsearch/`, `k8s/elk.yaml` |
| Infrastructure | Local Kubernetes cluster, Google Cloud scripts, CI | `k8s/`, `setup/`, `.github/` |

How the layers fit together, and the rules of the serving layer: [docs/lambda_pipeline.md](docs/lambda_pipeline.md).

## Data

| Source | Content |
|---|---|
| [BTS On-Time Performance](https://www.transtats.bts.gov/) | One row per scheduled flight: date, airline, flight number, airports, scheduled and actual times, delays, cancellations, causes |
| [Harvard Dataverse, doi:10.7910/DVN/HG7NV7](https://doi.org/10.7910/DVN/HG7NV7) | The same table for 1990-1999, which BTS no longer serves |
| [AviationStack](https://aviationstack.com/) | Live flight states as JSON |

## Run on a Kubernetes cluster

Needs Docker (about 8 GB of memory), `kubectl`, [kind](https://kind.sigs.k8s.io/) and Python 3.10.
The commands work in Linux, macOS and Git Bash on Windows.

```mermaid
flowchart LR
    subgraph cluster["kind cluster: 1 control plane, 2 workers"]
        K[["Kafka<br/>3 brokers, 3 copies"]]
        S["Spark on Kubernetes<br/>replay, window_stats, score_stream, verify"]
        H[("HDFS<br/>1 NameNode, 3 DataNodes")]
        C[("Cassandra<br/>serving store")]
        E[("Elasticsearch<br/>+ Kibana")]
    end
    D["Streamlit dashboard"]
    S -- reads history, keeps checkpoint --> H
    S -- replay --> K --> S
    S -- upserts windows --> C
    S -- upserts windows, predictions --> E
    C -- one partition per question --> D
    S -- Parquet --> D
```

HDFS, Cassandra and Elasticsearch do not fit together with Kafka and Spark in 8 GB, so one runs at a time:
`bash k8s/mode.sh hdfs`, `bash k8s/mode.sh serving` or `bash k8s/mode.sh elk`.

```bash
# 1. The master dataset (about 8 GB of downloads, 1.7 GB as Parquet)
uv sync
uv run python -m batch.ingest_history --output out/history

# 2. A cluster with one control plane and two workers
bash k8s/cluster.sh up out/history out/cluster

# 3. Batch measurements, then the batch layer
bash k8s/benchmark.sh
uv run python -m benchmarks.report --results out/cluster/bench/results.jsonl --output docs/cluster

# 4. The speed layer: replay a week into Kafka, compute windows, check them, lose an executor
#    (the Replayed flights tab of a dashboard with AERO_STREAM on the shared folder shows each step as it runs)
KILL_EXECUTOR=1 bash k8s/stream-demo.sh
KILL_BROKER=1 KILL_EXECUTOR=1 bash k8s/stream-demo.sh    # also kill a Kafka broker during the replay

# 5a. HDFS mode: the history and the checkpoint in HDFS, and a DataNode lost on purpose
bash k8s/hdfs.sh up
HDFS=1 KILL_BROKER=1 KILL_EXECUTOR=1 bash k8s/stream-demo.sh
bash k8s/hdfs-demo.sh
HDFS=1 bash k8s/benchmark.sh                             # the batch measurements on HDFS

# 5b. Serving mode: the results in Cassandra, read by the dashboard
bash k8s/mode.sh serving      # stops HDFS (its data stays), starts Cassandra
bash k8s/cassandra.sh up
CASSANDRA=1 KILL_BROKER=1 KILL_EXECUTOR=1 bash k8s/stream-demo.sh

# 5c. ELK mode: windows, alerts and the delay probability of each replayed flight in Elasticsearch
#     (SCORE=1 needs the delay model in the shared folder: see "Run without a cluster";
#      copy out/delay_model without its features/ folder to out/cluster/delay_model)
bash k8s/mode.sh elk          # stops HDFS and Cassandra, starts Elasticsearch and Kibana, runs setup.sh
ELASTIC=1 SCORE=1 bash k8s/stream-demo.sh
kubectl --context kind-aero -n aero port-forward svc/kibana 5601   # http://localhost:5601

# Spark web UI of every application: http://localhost:18080
kubectl --context kind-aero -n aero port-forward svc/history-server 18080

bash k8s/cluster.sh down
```

The dashboard on the cluster reads the shared folder (`/shared/stream`, `/shared/delay_model`, `/shared/serving`):

```bash
docker build -f dashboard/dockerfile -t aero-dashboard .
kind load docker-image aero-dashboard:latest --name aero
kubectl --context kind-aero apply -f k8s/dashboard.yaml
kubectl --context kind-aero -n aero port-forward svc/dashboard 8501   # http://localhost:8501
```

Or outside the cluster, on its Docker network, to read the Cassandra results:

```bash
docker run --network kind -p 8501:8501 -v "$PWD/out:/out" \
    -e AERO_STREAM=/out/cluster/stream -e AERO_CASSANDRA=aero-control-plane:30942 aero-dashboard
```

Measured results and screenshots: [docs/cluster/](docs/cluster/README.md).

## Run without a cluster

Needs Docker, Java 17, [uv](https://docs.astral.sh/uv/) and Linux, macOS or WSL (Spark does not write
files on plain Windows). On Windows, turn on Docker Desktop's WSL integration and run in Ubuntu.

### Quick start

```bash
uv sync
uv run python -m batch.ingest_history --output out/history   # the master dataset, once

bash run_local.sh infra     # Kafka, Elasticsearch, Kibana
bash run_local.sh batch     # batch views, analysis, abnormal days, delay models (once; SAME_DAY=0 on a small machine)
bash run_local.sh stream    # replay 19-20 July 2024, windows, check against batch, delay scores
bash run_local.sh live      # optional: one AviationStack request into the Live flights tab
bash run_local.sh ui        # dashboard
bash run_local.sh down      # stop everything; results stay in out/
```

| Address | What is there |
|---|---|
| http://localhost:8501 | Streamlit dashboard |
| http://localhost:5601/app/dashboards#/view/aero-speed-layer | Kibana dashboard |
| http://localhost:9000 | Kafdrop: the Kafka topics |

For `live`, put `AVIATIONSTACK_API_KEY=<your key>` in `aviation_stack/.env` (ignored by git). The free plan
has 100 requests a month; each run uses one. `FETCH=0 bash run_local.sh live` uses what is already in Kafka.

BTS refuses connections from some networks outside the US, VPNs and cloud machines. If the download
fails, copy `out/history` (`flights/` and `manifest/`, 1.7 GB) from someone who has it.

### Step by step

What `run_local.sh` runs, and the rest:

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
# The delay model, also exported without Spark (portable/) for the dashboard. Spark's scratch space
# goes to disk: on some Linux systems /tmp is in memory and too small for this job
SPARK_LOCAL_DIRS=$HOME/spark-tmp TMPDIR=$HOME/tmp PYSPARK_SUBMIT_ARGS="--driver-memory 5g pyspark-shell" \
    uv run python -m ml.delay_prediction --master out/history --output out/delay_model
# Keep this version, and use it only if it is not worse than the one in use
uv run python -m ml.registry promote --candidate out/delay_model --registry out/model_registry

# A second model that also knows the day so far (about 14 GB of memory, see below)
SPARK_LOCAL_DIRS=$HOME/spark-tmp TMPDIR=$HOME/tmp PYSPARK_SUBMIT_ARGS="--driver-memory 11g pyspark-shell" \
    uv run python -m ml.same_day --master out/history --output out/delay_model/same_day \
    --work $HOME/.cache/aero/same_day

# The delay probability of each replayed flight (same topic as window_stats); --same-day uses the second model
PYSPARK_SUBMIT_ARGS="--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4 pyspark-shell" \
    uv run python -m ml.score_stream --model out/delay_model --output out/stream --available-now \
    --max-offsets 5000 --same-day

# Elasticsearch and Kibana (http://localhost:5601/app/dashboards#/view/aero-speed-layer)
docker compose -f elasticsearch/docker-compose.yml up -d
bash elasticsearch/setup.sh         # templates, Kibana settings, dashboard; before the first write
# then add --elasticsearch localhost:9200 to window_stats and score_stream, and put the connector jar
# on PYSPARK_SUBMIT_ARGS with --jars (--packages fails: its pom names artifacts Maven Central lacks):
# https://repo1.maven.org/maven2/org/elasticsearch/elasticsearch-spark-30_2.12/8.19.25/elasticsearch-spark-30_2.12-8.19.25.jar

# Dashboard on http://localhost:8501 (built from the repository root)
docker build -f dashboard/dockerfile -t aero-dashboard .
docker run -p 8501:8501 -v "$PWD/out:/out" \
    -e AERO_SERVING=/out/serving -e AERO_STREAM=/out/stream -e AERO_ANALYTICS=/out/analytics \
    -e AERO_ANOMALY=/out/anomaly -e AERO_MODEL=/out/delay_model \
    -e AERO_KIBANA_URL="http://localhost:5601/app/dashboards#/view/aero-speed-layer" aero-dashboard
```

The monthly flow can also train the model again and let the registry decide whether to use it:
add `--retrain-model out/delay_model_new --registry out/model_registry` to `flow.batch_recompute_flow`.
The flow does not train the second model, and the registry judges a version by the first one only.

### The two delay models

| | `ml.delay_prediction` | `ml.same_day` |
|---|---|---|
| When it predicts | Any time ahead, from the schedule | 2 hours before departure |
| Knows | The schedule and delay rates of earlier years | Also the aircraft's previous flight, and the last 3 hours at the airports and the airline |
| Algorithm | Logistic regression (Spark MLlib) | LightGBM |
| Used by | The dashboard's form, and the stream | The stream with `--same-day` |

Both are trained on 2021-2022 and tested on 2024; their figures answer different questions and are shown
side by side in the dashboard. The second one is somewhat optimistic: BTS records the aircraft that really
flew. In the stream demonstration a flight is scored when its departure message arrives, with inputs as of two
hours before; a live system would need a schedule feed to score it ahead of time.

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
written to Cassandra and Elasticsearch, the monthly API with stand-ins for Google Cloud, the
dashboard, the Looker Studio export, the two models, the model without Spark (same probabilities as
Spark), the same-day inputs (nothing later than two hours before, and the same in the stream as in
training), the scoring job and the model registry. `uv.lock` pins every version. Lint:

```bash
uv run ruff check .
shellcheck -S warning $(git ls-files '*.sh')
```

GitHub Actions runs the tests and the linters on every push (`.github/workflows/tests.yml`), checks
the workflows (actionlint) and the Kubernetes manifests (kubeconform), and builds and starts the
dashboard image. The Google Cloud deployment (`.github/workflows/deploy.yml`) only runs when started
by hand, from the Actions tab, for the target chosen there: all, api, speed-vm or dashboard-image.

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
