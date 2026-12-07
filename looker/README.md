# Looker Studio dashboard

Looker Studio reads Google Sheets for free: no BigQuery, no billing, no card. `export.py` turns
the results of every layer into flat tables, and one Google Sheet holds them all.

```
results (parquet, CSV) ──► python -m looker.export ──► aero.xlsx ──► Google Sheet ──► Looker Studio
```

The Streamlit dashboard stays for the live demo (stream progress, fault injection, Cassandra
reads). Looker Studio is the report: history, trends, anomalies, the model.

## 1. Export

```bash
pip install openpyxl          # only for --xlsx
python -m looker.export --output looker/data --xlsx \
  --serving  <folder with batch_daily, batch_route, batch_airport> \
  --stream   <folder airport_windows written by the streaming job>
```

`--analytics`, `--anomaly` and `--model` default to `analytics/output`, `docs/results/anomaly` and
`docs/results/delay_model`. A source that is missing is skipped with a warning. `looker/data/` is
ignored by git: it is a copy of the results, not a source.

| Table | Rows | One row per | Use for |
|---|---:|---|---|
| `batch_daily` | 14,245 | day | daily flights, cancellations by cause, delay |
| `batch_route` | 7,702 | route | route ranking |
| `batch_airport` | 366 | airport | airport size |
| `delays_by_year` | 38 | year | 1987-2024 trend |
| `monthly_trends`, `day_of_week`, `departure_hour` | 12, 7, 24 | month, weekday, hour | seasonality |
| `top_airlines`, `top_routes` | 20, 30 | airline, route | rankings |
| `cancellation_analysis` | 88 | year and cause | cancellation causes |
| `anomaly_days`, `anomaly_events`, `anomaly_daily_scores` | 660, 315, 13,607 | flagged day, event, day | anomaly page |
| `model_metrics`, `feature_importance` | 8, 16 | model and split, feature | delay model page |
| `stream_airport_windows` | 22,230 | airport and hour | speed layer |

Rules every table follows: snake_case columns, rates as **fractions** (0.165, not 16.5), dates as
`YYYY-MM-DD`, timestamps as `YYYY-MM-DD HH:MM:SS`.

## 2. Google Sheet

1. Open [drive.google.com](https://drive.google.com), **New → File upload**, choose `looker/data/aero.xlsx`.
2. Open it, **File → Save as Google Sheets**. Every table is one tab.
3. Check that `flight_date` and `window_start` are recognised as dates (right-aligned).

## 3. Looker Studio

1. [lookerstudio.google.com](https://lookerstudio.google.com) → **Create → Report → Google Sheets**, pick the sheet and one tab.
   Each tab is its own data source: add one per page with **Add data**.
2. Set the field types in the data source: rate columns to **Numeric → Percent**, dates to **Date**.
3. Never average a rate. A rate is only right as a ratio of sums, so create calculated fields:

| Field | Formula | On |
|---|---|---|
| Delay rate | `SUM(dep_delayed15) / SUM(departures)` | `batch_daily` |
| Cancellation rate | `SUM(cancelled) / SUM(flights)` | `batch_daily` |
| Route delay rate | `SUM(delayed_flights) / SUM(flights)` | `batch_route` |
| Window delay rate | `SUM(delayed15) / SUM(departures)` | `stream_airport_windows` |
| Weather share of cancellations | `SUM(cancelled_weather) / SUM(cancelled)` | `batch_daily` |

   `delays_by_year`, `top_airlines` and the other analytics tables already hold the finished rate for
   one row per group, so a table or chart showing a single row per group can use the column as it is.

## 4. Pages

1. **Overview**: scorecards (flights, delay rate, cancellation rate); time series of `flight_date` with the date range control.
2. **Trends**: `delays_by_year` line, `monthly_trends` and `day_of_week` bars, `departure_hour` bars.
3. **Airlines and routes**: `top_airlines` table with a bar in the delay column, `top_routes` and `batch_route` ranking.
4. **Cancellations**: `cancellation_analysis` stacked bar by cause, and `cancelled_*` from `batch_daily` over time.
5. **Anomalies**: `anomaly_daily_scores` line with `anomaly_events` table beside it (COVID-19, September 11).
6. **Model**: `model_metrics` table (ROC AUC, PR AUC, Brier) and `feature_importance` bars.
7. **Speed layer**: `stream_airport_windows` by `window_start`, filtered by `origin`.

Share: **Share → Manage access**, then copy the link. Check that the link opens in a private window.

## Limits

- The Sheet is a snapshot: rerun the export and upload again after new results.
- Google Sheets accepts 10 million cells per file; this export is about 0.8 million.
- The streaming page shows a finished run, it does not refresh. The live view is the Streamlit dashboard.
