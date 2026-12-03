# Flight Analytics and Visualization

`flight_analytics.py` queries the flight history and draws the charts in `output/`.

## Results in `output/`

Computed with Spark on the local master dataset: **223,888,374 flights, October 1987 to
December 2024**. 1990-1999 come from the Harvard Dataverse copy of the BTS table
(see `../docs/lambda_pipeline.md`).

| Files | Content |
|---|---|
| `delays_by_year` | Delay, volume and cancellation per year; share of delay minutes by cause |
| `top_airlines`, `top_routes` | The largest airlines and busiest routes |
| `monthly_trends`, `day_of_week`, `departure_hour` | Seasonal, weekly and daily cycles |
| `cancellation_analysis` | Cancellation reasons |
| `table_info.csv` | Size of the analysed data |

## Definitions

* Delay rate: share of departed flights leaving 15 or more minutes late (`DepDel15`).
* Delay values are in minutes.
* Cancellation rate: cancelled flights over scheduled flights.
* Delay causes exist only for flights arriving 15 or more minutes late, from June 2003.
  The cause chart starts in 2004, the first full year.
* Cancellation reason codes start in June 2003. Earlier cancellations are not in the reason charts.
* Airline and route rankings cover the whole period, so carriers that no longer fly are included.

## Run on the local master dataset

```bash
python -m analytics.run_local --master /out/history --end-year 2024 --output /out/analytics_full
```

On a Docker machine with about 8 GB of memory, use
`PYSPARK_SUBMIT_ARGS="--master local[6] --driver-memory 4g pyspark-shell"`.
With more parallel tasks, file reads failed with "Cannot allocate memory".

## Run on BigQuery

```bash
python analytics/flight_analytics.py --project-id <id>     [--dataset-id aero_dataset] [--table-id flights_raw] [--output-dir analytics/output]
```

The project can also be given as `GCP_PROJECT_ID`. This path has not been run since the
queries were rewritten.
