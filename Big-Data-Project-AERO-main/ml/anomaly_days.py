"""Find days with abnormal cancellation rates across the whole history, and say what drove them.

A day is compared with its seasonal neighbourhood: days within 30 calendar days of the
same date, in the same year and up to three years on either side (leaving out the week
around the day itself). Median and MAD make the baseline insensitive to other bad days.
This looks backwards over history; it is not a real-time alarm.

Usage: python -m ml.anomaly_days --master /out/history --end-year 2024 --output /out/anomaly
"""

import argparse
import logging
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from us_bearu_monthly.app import serving_layer  # noqa: E402

logger = logging.getLogger(__name__)

WINDOW_DAYS = 30
YEARS_EACH_SIDE = 3
EXCLUDE_DAYS = 7
MIN_SCALE = 0.005  # half a percentage point, so very calm periods do not inflate scores
MIN_SCORE = 5.0
MIN_EXCESS_RATE = 0.03
REFERENCE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "reference_events.csv")


def seasonal_baseline(daily: pd.DataFrame) -> pd.DataFrame:
    """Add baseline, scale and score columns. daily needs flight_date and cancel_rate, sorted by date."""
    dates = pd.DatetimeIndex(daily["flight_date"])
    days = dates.values.astype("datetime64[D]").astype(int)
    rates = daily["cancel_rate"].to_numpy(float)
    baseline, scale = np.empty(len(daily)), np.empty(len(daily))
    for i, date in enumerate(dates):
        picked = []
        for k in range(-YEARS_EACH_SIDE, YEARS_EACH_SIDE + 1):
            centre = np.datetime64((date + pd.DateOffset(years=k)).date(), "D").astype(int)
            low = np.searchsorted(days, centre - WINDOW_DAYS, side="left")
            high = np.searchsorted(days, centre + WINDOW_DAYS, side="right")
            picked.append(np.arange(low, high))
        picked = np.concatenate(picked)
        neighbours = rates[picked[np.abs(days[picked] - days[i]) > EXCLUDE_DAYS]]
        baseline[i] = np.median(neighbours)
        scale[i] = max(1.4826 * np.median(np.abs(neighbours - baseline[i])), MIN_SCALE)
    return daily.assign(baseline=baseline, scale=scale, score=(rates - baseline) / scale)


def flag(daily: pd.DataFrame, min_score=MIN_SCORE, min_excess=MIN_EXCESS_RATE) -> pd.Series:
    return (daily["score"] >= min_score) & (daily["cancel_rate"] - daily["baseline"] >= min_excess)


def group_events(daily: pd.DataFrame, flagged: pd.Series) -> pd.DataFrame:
    """Merge flagged days that are at most one day apart into events."""
    bad = daily[flagged].copy()
    if bad.empty:
        return pd.DataFrame()
    bad["excess"] = bad["cancelled"] - bad["baseline"] * bad["flights"]
    bad["event"] = (bad["flight_date"].diff().dt.days.fillna(99) > 2).cumsum()
    rows = []
    for _, group in bad.groupby("event"):
        peak = group.loc[group["cancel_rate"].idxmax()]
        rows.append(
            {
                "start": group["flight_date"].min(),
                "end": group["flight_date"].max(),
                "flagged_days": len(group),
                "peak_date": peak["flight_date"],
                "peak_cancel_rate": peak["cancel_rate"],
                "baseline_at_peak": peak["baseline"],
                "cancelled": int(group["cancelled"].sum()),
                "excess_cancellations": int(round(group["excess"].sum())),
                "days": list(group["flight_date"]),
            }
        )
    return pd.DataFrame(rows)


def match_reference(events: pd.DataFrame, reference: pd.DataFrame):
    """Mark events that overlap a documented disruption, and the disruptions that were found."""
    names = []
    for _, event in events.iterrows():
        hits = reference[(reference["start"] <= event["end"]) & (reference["end"] >= event["start"])]
        names.append("; ".join(hits["name"]))
    found = []
    for _, item in reference.iterrows():
        hits = events[(events["start"] <= item["end"]) & (events["end"] >= item["start"])]
        found.append(len(hits) > 0)
    return events.assign(reference_event=names), reference.assign(detected=found)


def describe_drivers(flights, events: pd.DataFrame) -> pd.DataFrame:
    """For each event, the airports, airline and reason code behind the cancellations."""
    dates = sorted({d.date() for days in events["days"] for d in days})
    selected = flights.filter(F.col("FlightDate").isin(dates))

    def per_day(column):
        return (
            selected.groupBy("FlightDate", column)
            .agg(F.count("*").alias("flights"), F.sum("Cancelled").alias("cancelled"))
            .toPandas()
            .assign(FlightDate=lambda t: pd.to_datetime(t["FlightDate"]))
        )

    origins, carriers, codes = per_day("Origin"), per_day("Reporting_Airline"), per_day("CancellationCode")
    labels = {"A": "carrier", "B": "weather", "C": "air system", "D": "security"}
    rows = []
    for _, event in events.iterrows():
        days = event["days"]
        o = origins[origins["FlightDate"].isin(days)].groupby("Origin")[["flights", "cancelled"]].sum()
        c = carriers[carriers["FlightDate"].isin(days)].groupby("Reporting_Airline")[["flights", "cancelled"]].sum()
        k = codes[codes["FlightDate"].isin(days) & codes["CancellationCode"].isin(list(labels))]
        k = k.groupby("CancellationCode")["cancelled"].sum()
        top_airports = o.sort_values("cancelled", ascending=False).head(3)
        top = c.sort_values("cancelled", ascending=False).iloc[0]
        rows.append(
            {
                "top_airports": ", ".join(
                    f"{name} ({100 * r.cancelled / r.flights:.0f}%)" for name, r in top_airports.iterrows()
                ),
                "top_airline": c["cancelled"].idxmax(),
                "top_airline_share": top["cancelled"] / c["cancelled"].sum(),
                "main_reason": labels[k.idxmax()] if k.sum() > 0 else "not recorded",
                "main_reason_share": k.max() / k.sum() if k.sum() > 0 else np.nan,
            }
        )
    return pd.concat([events.reset_index(drop=True), pd.DataFrame(rows)], axis=1).drop(columns="days")


def plot_timeline(daily, flagged, path):
    fig, ax = plt.subplots(figsize=(14, 5))
    ax.plot(daily["flight_date"], 100 * daily["cancel_rate"], color="#257de0", linewidth=0.8, label="All days")
    bad = daily[flagged]
    ax.scatter(bad["flight_date"], 100 * bad["cancel_rate"], s=16, color="#f47230", zorder=3, label="Flagged as abnormal")
    ax.set_title("Daily cancellation rate and the days flagged as abnormal", loc="left", fontweight="bold")
    ax.set_ylabel("% of scheduled flights")
    ax.set_ylim(bottom=0)
    ax.grid(True, axis="y", color="#e7e7e7")
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.legend(frameon=False, loc="upper left")
    fig.tight_layout()
    fig.savefig(path, dpi=160)
    plt.close(fig)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Cancellation anomaly detection")
    parser.add_argument("--master", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--end-year", type=int, default=None)
    args = parser.parse_args()
    os.makedirs(args.output, exist_ok=True)

    spark = SparkSession.builder.appName("aero-anomaly").config("spark.sql.shuffle.partitions", "48").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    flights = spark.read.parquet(os.path.join(args.master, "flights"))
    if args.end_year:
        flights = flights.filter(F.col("Year") <= args.end_year)
    flights.createOrReplaceTempView("flights")

    daily = spark.sql(serving_layer.render("batch_daily", {"flights": "flights"})).toPandas()
    daily["flight_date"] = pd.to_datetime(daily["flight_date"])
    daily = daily.sort_values("flight_date").reset_index(drop=True)
    daily["cancel_rate"] = daily["cancelled"] / daily["flights"]
    daily = seasonal_baseline(daily)
    flagged = flag(daily)

    reference = pd.read_csv(REFERENCE_FILE, parse_dates=["start", "end"])
    reference = reference[
        (reference["end"] >= daily["flight_date"].min()) & (reference["start"] <= daily["flight_date"].max())
    ]

    events, checked = match_reference(group_events(daily, flagged), reference)
    events = describe_drivers(flights, events).sort_values("excess_cancellations", ascending=False)

    sensitivity = []
    for min_score, min_excess in ((3, 0.02), (4, 0.03), (5, 0.03), (6, 0.03), (8, 0.05)):
        mask = flag(daily, min_score, min_excess)
        e, r = match_reference(group_events(daily, mask), reference)
        top = e.sort_values("excess_cancellations", ascending=False).head(25)
        sensitivity.append(
            {
                "min_score": min_score,
                "min_excess_rate": min_excess,
                "flagged_days": int(mask.sum()),
                "events": len(e),
                "reference_found": int(r["detected"].sum()),
                "reference_total": len(r),
                "top25_matching_reference": int((top["reference_event"] != "").sum()),
            }
        )

    daily[flagged].to_csv(os.path.join(args.output, "anomaly_days.csv"), index=False)
    daily.to_csv(os.path.join(args.output, "daily_scores.csv"), index=False)
    events.to_csv(os.path.join(args.output, "anomaly_events.csv"), index=False)
    checked.to_csv(os.path.join(args.output, "reference_check.csv"), index=False)
    pd.DataFrame(sensitivity).to_csv(os.path.join(args.output, "anomaly_sensitivity.csv"), index=False)
    plot_timeline(daily, flagged, os.path.join(args.output, "anomaly_timeline.png"))

    print(f"{len(daily)} days, {int(flagged.sum())} flagged, {len(events)} events")
    print(pd.DataFrame(sensitivity).to_string(index=False))
    print(events.head(15).to_string(index=False))
    print(checked.to_string(index=False))
    spark.stop()


if __name__ == "__main__":
    main()
