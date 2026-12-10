# Lambda pipeline: batch, speed and serving layers

## How the layers fit together

| Layer | Input | Output |
|---|---|---|
| Batch | BTS monthly files, kept as the master dataset (`flights_raw` in BigQuery, Parquet locally) | `batch_daily`, `batch_route`, `batch_airport`, recomputed from the whole dataset |
| Speed | AviationStack → Kafka `aviation.flights` → Spark Structured Streaming | `aviation_flights_us`, US domestic flights only |
| Serving | both | `speed_flights`, `speed_daily`, `serving_daily`, `serving_live_flights` |

Rules of the serving layer:

* `serving_daily` takes every day up to the last day of the master dataset from the batch layer,
  and only later days from the speed layer. No day is counted twice.
* BTS publishes two to three months late, so there is a gap between the end of the batch data and today.
  The speed layer only covers the days it was running.
* The speed layer is a sample of what the API returns. Compare its rates, not its totals.
* `serving_live_flights` puts each live flight next to the three-year history of its route.

Each view is defined once, in `us_bearu_monthly/app/sql/`. BigQuery gets it through
`app/serving_layer.py`; the local Spark run uses the same files through `serving/local_serving.py`.

## Sources of the master dataset

BTS serves every month from 1987-10 on except 1990-1999. Those 120 months
(52,694,390 flights) come from the "Data Expo 2009" copy of the same BTS table on Harvard
Dataverse (doi:10.7910/DVN/HG7NV7, CC0), with the file checksums verified.

The two sources were compared on 1989 and 2000, which both serve
(`docs/results/source_crosscheck.csv`). Flight, cancellation, diversion and delay figures are
identical in every month. Only `Distance` differs: it is missing for 0.5% of the 1989 rows in
the Dataverse copy, and its total for 2000 differs by 0.001%.

## Scope of the speed layer

* The producer asks only for US carriers (`AVIATIONSTACK_AIRLINES`).
* The consumer keeps a flight only if both airports are in `aviation_stack/us_airports.csv`.
  Regenerate that file from the batch layer with `python -m serving.export_airports`.
* The serving views drop codeshare rows and keep the latest state of each flight.
* The consumer writes to a new table, `aviation_flights_us`.
  The old `aviation_flights` table mixes in foreign flights and is no longer written to.

## Windowed statistics on the stream

`streaming/window_stats.py` is a second Spark Structured Streaming job over the same messages.

| Part | How |
|---|---|
| Event time | Actual departure; the scheduled time for a cancelled flight. Local clock of the departure airport |
| Watermark | 30 minutes. A message that is not older than this is always counted; older ones may be dropped, and are counted when they are |
| Repeats | `dropDuplicatesWithinWatermark` on date, flight, origin and scheduled time |
| Airports | One-hour tumbling windows |
| Airlines | Three-hour windows sliding every hour |
| Alerts | Airport hours with 10+ flights whose delay rate is 25 points, or cancellation rate 10 points, above the airport's usual level in `batch_route` |
| Output | One Parquet folder per micro-batch, overwritten if Spark repeats the batch |

The live API returns too little for a demonstration, so `streaming/replay.py` sends historical
flights into a separate topic, `aviation.replay`, and can make a share of them late or repeated.
`streaming/verify.py` compares the windows with a batch computation of the same flights.
The job is not part of the VM deployment.

## Scheduled batch recompute

| Where | How |
|---|---|
| Google Cloud | Cloud Scheduler calls `POST /api/v1/us_bearu/collect-data/next` on the 20th of each month. It loads newly published months (at most 3 per run) and rebuilds the serving layer. Create the job with `setup/schedule_batch.sh`. |
| Anywhere else | `python -m flow.batch_recompute_flow ...` (Prefect). `--once` runs now; without it the flow is served on `--cron`. |

Loading a month that is already in `flights_raw` does nothing, so reruns do not duplicate rows.

## Run locally

Inside the Spark container, from the repository root:

```bash
# 1. Master dataset, 1987-10 to 2024-12 (about 8 GB of downloads)
python -m batch.ingest_history --output /out/history

# 2. Batch and serving views
python -m serving.local_serving --master /out/history --speed /out/aviation_flights_us --output /out/serving
python -m serving.export_airports --serving /out/serving --output /out/us_airports.csv

# 3. Analysis and models
python -m analytics.run_local --master /out/history --end-year 2024 --output /out/analytics_full
python -m ml.anomaly_days --master /out/history --end-year 2024 --output /out/anomaly
# the delay model needs about 5 GB of driver memory
PYSPARK_SUBMIT_ARGS="--master local[4] --driver-memory 5g pyspark-shell" \
  python -m ml.delay_prediction --master /out/history --output /out/delay_model

# 4. Keep the real-time views fresh while the producer and consumer run
python -m serving.local_serving --speed-only --speed /out/aviation_flights_us --output /out/serving --watch 30
```

The dashboard (`dashboard/`) reads those four output folders:

```bash
docker build -f dashboard/dockerfile -t aero-dashboard .   # from the repository root
docker run -p 8501:8501 -v /path/to/out:/out \
  -e AERO_SERVING=/out/serving -e AERO_ANALYTICS=/out/analytics_full \
  -e AERO_ANOMALY=/out/anomaly -e AERO_MODEL=/out/delay_model aero-dashboard
```

## Results

The results chapter of the report is `docs/results/results_chapter.tex`
(`results_chapter_preview.pdf` is a standalone build of it). Its numbers come from a local run;
the tables behind them are in `docs/results/anomaly/`, `docs/results/delay_model/` and
`analytics/output/`. To add it to the report, copy the `.tex` file and `docs/results/figures/`
next to the report source, load `amsmath`, `booktabs`, `graphicx`, `tabularx` and `hyperref`,
and `\input{results_chapter}` where the chapter belongs.

`python docs/results/make_figures.py` redraws the delay model figure from the CSV files.
`preview.tex` builds the preview:

```bash
cd docs/results
docker run --rm -v "$PWD:/data" -w /data --entrypoint sh pandoc/latex:latest \
  -c "tlmgr install placeins && pdflatex preview.tex && pdflatex preview.tex"
```

## Deploying to Google Cloud

These steps have been checked only locally (image builds, a BigQuery emulator, mocked clients),
not against a real Google Cloud project. The VM, Cloud Run and the data cost money while they exist.

### Settings

| Setting | Where it is set | Default |
|---|---|---|
| `GCP_PROJECT_ID` | GitHub secret; shell variable for the scripts | none, required |
| `GCP_SA_KEY` | GitHub secret: key of the deploy account | none, required |
| `AVIATIONSTACK_API_KEY` | GitHub secret | none, required |
| `GCS_BUCKET` | GitHub variable | `<project>-aero-data` |
| `AVIATIONSTACK_POLL_SECONDS` | GitHub variable | `3600` on the VM. Each poll uses one request of your quota |
| `VM_NAME`, `VM_ZONE` | GitHub variables; shell variables for `provision_gcp.sh` | `aero-speed`, `asia-east2-a` |
| `AVIATION_TABLE` | `aviation_stack/.env` on the VM, only if you want another table | `<project>.aero_dataset.aviation_flights_us` |

### Steps

1. **Create the resources**, once, as a project owner (for example in Cloud Shell):
   `GCP_PROJECT_ID=<id> bash setup/provision_gcp.sh`.
   It creates the registry, the bucket, the VM, two service accounts and their roles,
   and prints the GitHub secrets and variables to add.

2. **Create the tables and load the history** from a machine that holds the master dataset.
   A key of the `aero-vm` account is enough; point `GOOGLE_APPLICATION_CREDENTIALS` at it.

   ```bash
   export GCP_PROJECT_ID=<id>
   python -m setup.setup_bigquery
   python -m batch.ingest_history --output <folder>              # skips months it already has
   python -m batch.load_to_bigquery --master <folder> --dry-run  # shows what would be loaded
   python -m batch.load_to_bigquery --master <folder>
   ```

   This loads the 28 columns the project uses and includes 1990-1999, which BTS no longer serves.
   `flights_raw` is partitioned by month. A table partitioned by day cannot hold the full history
   (about 13,600 days against a limit of 10,000 partitions); the loader refuses such a table.

3. **Deploy**: push to `main`. The workflow deploys the API (authentication required, 15 minute
   timeout, 2 GB) and runs `aviation_stack/vm-start.sh` on the VM, which installs Docker,
   downloads the BigQuery connector and starts Zookeeper, Kafka, Kafdrop, the consumer and the
   producer. Run the same script by hand after editing `.env` on the VM.

4. **Create the schedule** and run it once, which also builds the serving layer:

   ```bash
   GCP_PROJECT_ID=<id> bash setup/schedule_batch.sh
   gcloud scheduler jobs run aero-monthly-batch --project <id> --location asia-east1
   ```

   Each run loads at most 3 newly published months. To catch up faster, ingest up to the latest
   month in step 2 (`--end YYYY-MM`).

5. **Real-time views** are skipped until `aviation_flights_us` exists. Once the consumer has
   written data, run the scheduler job again.

Check the speed layer on the VM with
`sudo docker compose -f docker-compose.yml -f docker-compose.app.yml logs -f consumer producer`
in `~/big_data/aviation_stack` (the folder belongs to the account that deployed it).

## Looker Studio

The existing report cannot be edited from this repository. Changes to make by hand:

1. Batch charts: use `batch_daily` and sum `flights`, `cancelled`, `dep_delayed15`.
2. Real-time charts: use `serving_live_flights` and `serving_daily` instead of the old `aviation_flights` table.
3. Rename "Avg Delayed Hour": `DepDelay` is in **minutes**.
4. Delay causes: show each cause's share of delay minutes. Causes exist only for flights
   arriving 15+ minutes late, from June 2003.
5. Cancellation reasons: leave out rows without a code (all cancellations before June 2003).
6. Check the table month by month against `docs/results/monthly_row_counts.csv`. The totals agree
   (the report shows 223.9 million rows, the master dataset has 223,888,374 for 1987-10 to 2024-12),
   but equal totals do not prove that every month matches.

```sql
SELECT Year, Month, COUNT(*) AS bigquery_rows
FROM `<project>.aero_dataset.flights_raw`
GROUP BY Year, Month
ORDER BY Year, Month
```

On the cluster the job can also write each window to Cassandra (`--cassandra`), the serving store of
the speed layer: one table per question, partitioned by airport or airline, so the dashboard reads
one partition instead of scanning files. A window keeps its primary key, so writing it again replaces
it. See [docs/cluster/README.md](cluster/README.md#cassandra).
