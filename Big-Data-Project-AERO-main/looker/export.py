"""Export the AERO results as flat tables for Looker Studio.

Looker Studio reads Google Sheets (free, no billing). This script turns the batch,
analytics, anomaly, model and streaming results into one CSV per table, and
optionally into one .xlsx workbook with one sheet per table, which Google Drive
converts into a single Google Sheet.

    python -m looker.export --output looker/data --xlsx
    python -m looker.export --serving out/serving --stream out/stream/airport_windows

Rules every table follows, so the dashboard needs no cleaning:
  * column names are snake_case;
  * rates are fractions between 0 and 1 (the analytics CSVs hold percent, 0-100);
  * dates are YYYY-MM-DD and timestamps are YYYY-MM-DD HH:MM:SS;
  * rates are never meant to be averaged: use SUM(count) / SUM(count) in Looker.
"""

import argparse
import calendar
import logging
import os
import sys

import pandas as pd

log = logging.getLogger("looker.export")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Stream windows use this origin as a marker for "no data", it is not an airport
MARKER_ORIGIN = "ZZZ"

RENAMES = {
    "Year": "year",
    "Month": "month",
    "DayOfWeek": "day_of_week",
    "Reporting_Airline": "airline",
    "Origin": "origin",
    "Dest": "dest",
    "CancellationCode": "cancellation_code",
}
# Analytics CSVs hold these in percent
PERCENT_COLUMNS = ["delay_rate_15min", "cancellation_rate"]

ANALYTICS_TABLES = [
    "delays_by_year",
    "monthly_trends",
    "day_of_week",
    "departure_hour",
    "top_airlines",
    "top_routes",
    "cancellation_analysis",
]


def snake(df):
    return df.rename(columns=lambda c: RENAMES.get(c, c.lower()))


def rounded(df, digits=6):
    floats = df.select_dtypes("float").columns
    df[floats] = df[floats].round(digits)
    return df


def as_dates(series):
    """Date-only values: CSV shows YYYY-MM-DD and a spreadsheet gets real date cells."""
    return pd.to_datetime(series).dt.date


def analytics_table(name, df):
    df = snake(df)
    for column in PERCENT_COLUMNS:
        if column in df:
            df[column] = df[column] / 100
    if name == "monthly_trends":
        df.insert(1, "month_name", df["month"].map(lambda m: calendar.month_abbr[int(m)]))
    return rounded(df)


def batch_daily(df):
    df = df.copy()
    day = pd.to_datetime(df["flight_date"])
    df["flight_date"] = day.dt.date
    df.insert(1, "year", day.dt.year)
    df.insert(2, "month", day.dt.month)
    return rounded(df.sort_values("flight_date")).reset_index(drop=True)


def batch_route(df):
    df = df.rename(columns={"dep_delay15_rate": "delay_rate"})
    df["cancel_rate"] = pd.to_numeric(df["cancel_rate"])  # the view stores it as a decimal
    df.insert(0, "route", df["origin"] + " → " + df["dest"])
    # The view keeps rates only; these counts (rounded) let Looker sum and divide
    # A route with no departures has no delay rate: the count stays empty instead of 0
    df["cancelled_flights"] = (df["flights"] * df["cancel_rate"]).round().astype("Int64")
    df["delayed_flights"] = (df["flights"] * df["delay_rate"]).round().astype("Int64")
    return rounded(df.sort_values("flights", ascending=False)).reset_index(drop=True)


def batch_airport(df):
    return df.rename(columns={"airport": "origin"}).sort_values("departures", ascending=False).reset_index(drop=True)


def stream_windows(df):
    df = df[df["origin"] != MARKER_ORIGIN].copy()
    if "batch_id" in df:
        df["batch_id"] = df["batch_id"].astype(str).astype(int)
        # A window rewritten by a later micro-batch replaces the earlier one
        df = df.sort_values("batch_id").drop_duplicates(["window_start", "origin"], keep="last")
    df["window_date"] = as_dates(df["window_start"])
    df["window_hour"] = pd.to_datetime(df["window_start"]).dt.hour
    return rounded(df.sort_values(["window_start", "origin"])).reset_index(drop=True)


def anomaly_days(df):
    df = df.copy()
    df["flight_date"] = as_dates(df["flight_date"])
    return rounded(df)


def anomaly_events(df):
    df = df.copy()
    for column in ("start", "end", "peak_date"):
        df[column] = as_dates(df[column])
    return rounded(df)


def read_csv(folder, name):
    path = os.path.join(folder, name + ".csv")
    if not os.path.isfile(path):
        log.warning("missing %s, table skipped", path)
        return None
    return pd.read_csv(path)


def read_parquet(path):
    if not os.path.exists(path):
        log.warning("missing %s, table skipped", path)
        return None
    return pd.read_parquet(path)


def build(analytics=None, anomaly=None, model=None, serving=None, stream=None):
    """Return {table name: DataFrame}. A source that is None or missing is skipped."""
    tables = {}

    def add(name, df, transform):
        if df is not None:
            tables[name] = transform(df)

    if serving:
        for name, transform in (("batch_daily", batch_daily), ("batch_route", batch_route),
                                ("batch_airport", batch_airport)):
            add(name, read_parquet(os.path.join(serving, name)), transform)
    if analytics:
        for name in ANALYTICS_TABLES:
            add(name, read_csv(analytics, name), lambda df, name=name: analytics_table(name, df))
    if anomaly:
        add("anomaly_days", read_csv(anomaly, "anomaly_days"), anomaly_days)
        add("anomaly_events", read_csv(anomaly, "anomaly_events"), anomaly_events)
        add("anomaly_daily_scores", read_csv(anomaly, "daily_scores"), anomaly_days)
    if model:
        add("model_metrics", read_csv(model, "metrics"), rounded)
        add("feature_importance", read_csv(model, "feature_importance"), rounded)
    if stream:
        add("stream_airport_windows", read_parquet(stream), stream_windows)
    return tables


def write_csv(tables, output):
    os.makedirs(output, exist_ok=True)
    for name, df in tables.items():
        df.to_csv(os.path.join(output, name + ".csv"), index=False, encoding="utf-8")


def write_xlsx(tables, path):
    try:
        import openpyxl  # noqa: F401
    except ImportError:
        sys.exit("--xlsx needs openpyxl: pip install openpyxl")
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        for name, df in tables.items():
            df.to_excel(writer, sheet_name=name[:31], index=False)  # Excel limits sheet names to 31


def default(*parts):
    path = os.path.join(ROOT, *parts)
    return path if os.path.exists(path) else None


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--analytics", default=default("analytics", "output"), help="folder of the analytics CSVs")
    parser.add_argument("--anomaly", default=default("docs", "results", "anomaly"), help="folder of the anomaly CSVs")
    parser.add_argument("--model", default=default("docs", "results", "delay_model"), help="folder of the delay model CSVs")
    parser.add_argument("--serving", help="folder with the batch views batch_daily, batch_route, batch_airport (parquet)")
    parser.add_argument("--stream", help="folder of the airport_windows parquet written by the streaming job")
    parser.add_argument("--output", default=os.path.join(ROOT, "looker", "data"), help="where the CSV files go")
    parser.add_argument("--xlsx", action="store_true", help="also write aero.xlsx, one sheet per table")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    tables = build(args.analytics, args.anomaly, args.model, args.serving, args.stream)
    if not tables:
        sys.exit("nothing to export: no source folder found")
    write_csv(tables, args.output)
    if args.xlsx:
        write_xlsx(tables, os.path.join(args.output, "aero.xlsx"))
    for name, df in tables.items():
        log.info("%-24s %8d rows  %2d columns", name, len(df), df.shape[1])
    return tables


if __name__ == "__main__":
    main()
