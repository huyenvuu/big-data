"""A second delay model that also knows the day so far: LightGBM, two hours before departure.

On top of the inputs of ml.delay_prediction it gets what had happened by then: how the aircraft's
previous two flights went and what is left of their delay after the time on the ground, and the
departures of the last three hours from the origin, the destination, the airline and the airline at
the origin. features() computes these for training here and for the stream in ml.score_stream, so
both mean the same. The airline and the two airports themselves are inputs too, see encode().

All clock times are moved to Atlanta's time first (the offset of each airport is read off the
schedule, month by month), so "two hours before" is the same instant everywhere.

One caveat: BTS records the aircraft that really flew, which two hours earlier might still have
been another one, so the figures are somewhat optimistic.

Split as in ml.delay_prediction: train on 2021-2022, choose on 2023, report on 2024. The model
goes to the same_day/ folder of that model:

Usage: python -m ml.same_day --master /out/history --output /out/delay_model/same_day
"""

import argparse
import datetime as dt
import hashlib
import json
import logging
import os
import subprocess
import sys

import numpy as np
import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from ml import delay_prediction as dp

logger = logging.getLogger(__name__)

HORIZON = 120  # the prediction is made this many minutes before the scheduled departure
LOOKBACK = 180  # and looks at the departures of the three hours before that
TURN = 35  # minutes an aircraft needs on the ground at least; a longer stop makes up for delay
# An event older than this cannot reach a flight's inputs: each of the aircraft's previous two flights
# is due within a day of the next one's departure, and takes 12 hours at most
REACH = 2 * (1440 + 720)
EPOCH = "2018-01-01"
NAME = "LightGBM with the day so far"

GROUPS = ["origin", "airline", "airline_origin", "dest"]
INBOUND = ["turnaround", "inbound_dep_delay", "inbound_arr_delay", "inbound_overdue"]
# inbound is the aircraft's previous flight, earlier the one before that
CHAIN = ["expected_late", "inbound_expected_delay", "inbound_waiting", "inbound_state", "earlier_delay",
         "earlier_turnaround", "aircraft_leg"]
SAME_DAY = [f"{g}_{what}" for g in GROUPS for what in ("departures", "late_rate", "delay", "cancelled")]
SAME_DAY += INBOUND + CHAIN
WHO = {"airline_code": "Reporting_Airline", "origin_code": "Origin", "dest_code": "Dest"}  # input -> column with the name
INPUTS = dp.FEATURES + SAME_DAY + list(WHO)
# One scheduled flight on the common clock: t is its scheduled departure in minutes, arrival_t its arrival
FLIGHT_COLUMNS = ["id", "t", "arrival_t", "airline", "tail", "origin", "dest", "dep_delay", "arr_delay", "cancelled"]
KEYS = ["FlightDate", "Reporting_Airline", "Flight_Number_Reporting_Airline", "Origin"]

TRAIN_ROWS = 4_000_000
PARAMS = {"objective": "binary", "metric": "auc", "num_leaves": 127, "learning_rate": 0.05, "min_data_in_leaf": 1000,
          "feature_fraction": 0.8, "bagging_fraction": 0.8, "bagging_freq": 1, "lambda_l2": 5.0, "cat_smooth": 200,
          "seed": dp.SEED, "verbosity": -1}


def clock(column):
    """BTS HHMM -> minutes after midnight; 2400 is the midnight that ends the day."""
    return (F.col(column) / 100).cast("int") * 60 + F.col(column) % 100


def day_number(date):
    return F.datediff(date, F.lit(EPOCH))


def airport_offsets(flights: DataFrame) -> pd.DataFrame:
    """Minutes each airport's clock is ahead of Atlanta's, per month: (Year, Month, airport, offset)."""
    # Scheduled arrival - departure - flying time is the difference between the two airports' clocks
    difference = (clock("CRSArrTime") - clock("CRSDepTime") - F.col("CRSElapsedTime") + 720 + 2880) % 1440 - 720
    routes = (
        flights.filter(F.col("CRSElapsedTime").isNotNull())
        .groupBy("Year", "Month", "Origin", "Dest")
        .agg(F.percentile_approx(F.round(difference / 60) * 60, 0.5).alias("difference"))
        .toPandas()
    )
    rows = []
    for (year, month), group in routes.groupby(["Year", "Month"]):
        known = group["Origin"].value_counts()
        reference = "ATL" if "ATL" in known else known.index[0]
        offset = {reference: 0.0}
        pairs = list(group[["Origin", "Dest", "difference"]].itertuples(index=False))
        for _ in range(4):  # airports reached through others
            for origin, dest, d in pairs:
                if origin in offset and dest not in offset:
                    offset[dest] = offset[origin] + d
                elif dest in offset and origin not in offset:
                    offset[origin] = offset[dest] - d
        rows += [(int(year), int(month), airport, float(value)) for airport, value in offset.items()]
    return pd.DataFrame(rows, columns=["Year", "Month", "airport", "offset"])


def from_history(flights: DataFrame, offsets: DataFrame) -> DataFrame:
    """BTS rows with an id as FLIGHT_COLUMNS."""
    departed = F.col("Cancelled") == 0
    return (
        flights.join(F.broadcast(offsets.withColumnRenamed("airport", "Origin")), ["Year", "Month", "Origin"])
        .withColumn("t", (day_number("FlightDate") * 1440 + clock("CRSDepTime") - F.col("offset")).cast("long"))
        .select(
            "id", "t", (F.col("t") + F.col("CRSElapsedTime")).cast("long").alias("arrival_t"),
            F.col("Reporting_Airline").alias("airline"),
            F.when(F.col("Tail_Number") != "", F.col("Tail_Number")).alias("tail"),
            F.col("Origin").alias("origin"), F.col("Dest").alias("dest"),
            F.when(departed, F.col("DepDelay")).alias("dep_delay"), F.col("ArrDelay").alias("arr_delay"),
            F.col("Cancelled").alias("cancelled"),
        )
    )


def _recent(events, asking, name, event_key, asking_key):
    """Departures sharing event_key with the asking flight's asking_key, in the hours up to the prediction."""
    key = [f"k{i}" for i in range(len(event_key))]
    departed = F.col("cancelled") == 0
    left_at = (F.col("t") + F.coalesce("dep_delay", F.lit(0))).cast("long")
    happened = events.select(
        *[F.col(c).alias(k) for c, k in zip(event_key, key)], left_at.alias("at"), F.lit(None).cast("long").alias("id"),
        F.when(departed, 1).otherwise(0).alias("departed"),
        F.when(departed & F.col("dep_delay").isNotNull(), (F.col("dep_delay") >= 15).cast("double")).alias("late"),
        F.when(departed, F.col("dep_delay")).alias("delay"), F.col("cancelled").cast("double").alias("cancel"))
    questions = asking.select(
        *[F.col(c).alias(k) for c, k in zip(asking_key, key)], F.col("t").alias("at"), "id", F.lit(0).alias("departed"),
        F.lit(None).cast("double").alias("late"), F.lit(None).cast("double").alias("delay"),
        F.lit(0.0).alias("cancel"))
    window = Window.partitionBy(*key).orderBy("at").rangeBetween(-(HORIZON + LOOKBACK), -HORIZON)
    return (
        happened.unionByName(questions)
        .select("id", F.sum("departed").over(window).alias(f"{name}_departures"),
                F.avg("late").over(window).alias(f"{name}_late_rate"), F.avg("delay").over(window).alias(f"{name}_delay"),
                F.sum("cancel").over(window).alias(f"{name}_cancelled"))
        .filter(F.col("id").isNotNull())
    )


def _progress(p, known_at):
    """(has left, has landed, delay so far) at known_at of the flight in the columns p_*."""
    left = F.coalesce(F.col(f"{p}_t") + F.col(f"{p}_dep_delay") <= known_at, F.lit(False))
    landed = F.coalesce(F.col(f"{p}_arrival_t") + F.col(f"{p}_arr_delay") <= known_at, F.lit(False))
    # Still in the air or at the gate although due: at least as late as it is overdue
    delay = (
        F.when(landed, F.col(f"{p}_arr_delay"))
        .when(left, F.greatest(F.col(f"{p}_dep_delay"), known_at - F.col(f"{p}_arrival_t")))
        .otherwise(F.greatest(known_at - F.col(f"{p}_t"), F.lit(0)))
    )
    return left, landed, delay


def _aircraft(events):
    """INBOUND and CHAIN: the aircraft's previous two flights, each if it was due where the next one starts, within a day."""
    tail = Window.partitionBy("tail").orderBy("t", "id")
    # A day of an aircraft starts at 4 in the morning, Atlanta's time
    day = Window.partitionBy("tail", F.floor((F.col("t") - 240) / 1440)).orderBy("t", "id")
    columns = ("t", "arrival_t", "dep_delay", "arr_delay", "origin", "dest")
    known_at = F.col("t") - HORIZON

    def spare(turnaround):
        return F.greatest(turnaround - TURN, F.lit(0))

    turnaround, earlier_turnaround = F.col("t") - F.col("p_arrival_t"), F.col("p_t") - F.col("q_arrival_t")
    follows = (F.col("p_dest") == F.col("origin")) & turnaround.between(0, 1440)
    earlier_follows = follows & (F.col("q_dest") == F.col("p_origin")) & earlier_turnaround.between(0, 1440)
    left, landed, delay = _progress("p", known_at)
    _, _, earlier_delay = _progress("q", known_at)
    # Until the previous flight leaves, it will be as late as the flight before it makes it, if not later already
    handed_on = F.when(earlier_follows, earlier_delay - spare(earlier_turnaround))
    expected = F.when(left | landed, delay).otherwise(F.greatest(delay, handed_on))
    found = {
        "turnaround": turnaround,
        "inbound_dep_delay": F.when(F.col("p_t") + F.col("p_dep_delay") <= known_at, F.col("p_dep_delay")),
        "inbound_arr_delay": F.when(F.col("p_arrival_t") + F.col("p_arr_delay") <= known_at, F.col("p_arr_delay")),
        # Not landed although it should have: it is at least this late
        "inbound_overdue": F.when(F.col("p_arrival_t") + F.coalesce("p_arr_delay", F.lit(0)) > known_at,
                                  F.greatest(known_at - F.col("p_arrival_t"), F.lit(0))).otherwise(0),
        "expected_late": expected - spare(turnaround),
        "inbound_expected_delay": expected,
        "inbound_waiting": F.when(left | landed, 0).otherwise(F.greatest(known_at - F.col("p_t"), F.lit(0))),
        "inbound_state": left.cast("int") + landed.cast("int"),  # 0 not left, 1 in the air, 2 landed
    }
    return (
        events.filter(F.col("tail").isNotNull())
        .select("id", "t", "origin", (F.row_number().over(day) - 1).alias("aircraft_leg"),
                *[F.lag(c, k).over(tail).alias(f"{p}_{c}") for k, p in ((1, "p"), (2, "q")) for c in columns])
        .select("id", "aircraft_leg", *[F.when(follows, value).alias(name) for name, value in found.items()],
                F.when(earlier_follows, earlier_delay).alias("earlier_delay"),
                F.when(earlier_follows, earlier_turnaround).alias("earlier_turnaround"))
    )


def features(events: DataFrame, asking: DataFrame) -> DataFrame:
    """(id, SAME_DAY) of each asking flight, from events: FLIGHT_COLUMNS of all flights known, the asking ones included.

    Only what had happened HORIZON minutes before the flight's departure reaches its row.
    """
    found = asking.select("id")
    for name, event_key, asking_key in (
        ("origin", ["origin"], ["origin"]),
        ("airline", ["airline"], ["airline"]),
        ("airline_origin", ["airline", "origin"], ["airline", "origin"]),
        ("dest", ["origin"], ["dest"]),  # departures from the destination in the same hours
    ):
        found = found.join(_recent(events, asking, name, event_key, asking_key), "id", "left")
    return found.join(_aircraft(events), "id", "left").select("id", *SAME_DAY)


def airline_and_airport_codes(frame):
    """The names encode() numbers, from the training flights."""
    airports = set(frame["Origin"].unique()) | set(frame["Dest"].unique())
    return {"airline": sorted(frame["Reporting_Airline"].unique()), "airport": sorted(airports)}


def encode(frame, codes):
    """Add the WHO inputs to a pandas frame: the place of each name in codes, empty for a name not in it."""
    for column, name in WHO.items():
        known = codes["airline" if name == "Reporting_Airline" else "airport"]
        numbers = pd.Categorical(frame[name], categories=known).codes
        frame[column] = np.where(numbers < 0, np.nan, numbers).astype("float32")
    return frame.drop(columns=list(WHO.values()))


def build(spark, master, work):
    """Write the training inputs of every split year to work/features/<year>, and the airport offsets."""
    years = dp.TRAIN_YEARS + [dp.VALID_YEAR, dp.TEST_YEAR]
    raw = spark.read.parquet(os.path.join(master, "flights")).filter(
        F.col("Year").between(min(years) - dp.HISTORY_YEARS, max(years)))
    offsets = airport_offsets(raw.filter(F.col("Year").isin(years)))
    os.makedirs(work, exist_ok=True)
    offsets.to_csv(os.path.join(work, "offsets.csv"), index=False)

    # An id per flight, written once so it stays the same however often it is read
    raw.withColumn("id", F.monotonically_increasing_id()).write.mode("overwrite").parquet(os.path.join(work, "base"))
    flights = spark.read.parquet(os.path.join(work, "base"))
    events = from_history(flights.filter(F.col("Year").isin(years)), spark.createDataFrame(offsets))
    features(events, events).write.mode("overwrite").parquet(os.path.join(work, "today"))
    today = spark.read.parquet(os.path.join(work, "today"))

    completed = dp.prepare(flights).persist(StorageLevel.DISK_ONLY)
    for year in years:
        history = completed.filter(F.col("Year").between(year - dp.HISTORY_YEARS, year - 1))
        overall = history.agg(F.avg("label")).first()[0]
        target = completed.filter(F.col("Year") == year)
        for name, keys in dp.HISTORY_KEYS.items():
            rates = history.groupBy(*keys).agg(dp.history_rate(overall, name))
            target = target.join(rates, keys, "left").fillna(overall, subset=[name])
        (
            target.join(today, "id", "left")
            .select(*KEYS, "Dest", "label", *dp.FEATURES, *SAME_DAY)
            .fillna(0, subset=dp.NUMERIC)
            .write.mode("overwrite").parquet(os.path.join(work, "features", str(year)))
        )
        logger.info("Inputs of %d written", year)


def metrics(labels, p):
    """The columns of ml.delay_prediction's metrics.csv."""
    labels, p = np.asarray(labels, dtype="float64"), np.asarray(p, dtype="float64")
    order = np.argsort(-p, kind="stable")
    hits, scores = labels[order], p[order]
    # One point per distinct score, so ties count the same whatever their order
    last = np.r_[np.flatnonzero(np.diff(scores)), len(scores) - 1]
    true_positives = np.cumsum(hits)[last]
    flagged = last + 1.0
    positives, negatives = labels.sum(), len(labels) - labels.sum()
    recall = true_positives / positives
    fall_out = (flagged - true_positives) / negatives
    clipped = np.clip(p, 1e-9, 1 - 1e-9)
    top = labels[p >= np.quantile(p, 0.9)].mean()
    return {
        "flights": len(labels),
        "delay_rate": labels.mean(),
        "roc_auc": float(np.trapz(np.r_[0.0, recall], np.r_[0.0, fall_out])),
        "pr_auc": float(np.sum(np.diff(np.r_[0.0, recall]) * true_positives / flagged)),
        "brier": float(np.mean((p - labels) ** 2)),
        "log_loss": float(np.mean(-(labels * np.log(clipped) + (1 - labels) * np.log(1 - clipped)))),
        "top10pct_delay_rate": top,
        "top10pct_lift": top / labels.mean(),
    }


def best_threshold(labels, p):
    """The probability to flag from that gives the highest F1."""
    labels = np.asarray(labels)
    thresholds = np.arange(0.05, 0.61, 0.01)
    f1 = [2 * ((p >= t) & (labels == 1)).sum() / ((p >= t).sum() + labels.sum()) for t in thresholds]
    return round(float(thresholds[int(np.argmax(f1))]), 2)


def train(work, output, train_rows=TRAIN_ROWS):
    """Fit LightGBM on the built inputs and save model, offsets and metrics to output."""
    import lightgbm as lgb
    import pyarrow.parquet as pq

    names, numbers = list(WHO.values()), dp.FEATURES + SAME_DAY

    def load(year):
        table = pq.read_table(os.path.join(work, "features", str(year)), columns=["label", *numbers, *names],
                              read_dictionary=names)  # names as numbers with a list, to save memory
        return table.to_pandas().astype({c: "float32" for c in numbers})

    parts = []
    for year in dp.TRAIN_YEARS:
        frame = load(year)
        parts.append(frame.sample(min(len(frame), train_rows // len(dp.TRAIN_YEARS)), random_state=dp.SEED))
        del frame
    sample = pd.concat(parts, ignore_index=True)
    del parts
    codes = airline_and_airport_codes(sample)
    sample = encode(sample, codes)
    valid, test = encode(load(dp.VALID_YEAR), codes), encode(load(dp.TEST_YEAR), codes)
    stop = valid.sample(min(len(valid), 1_000_000), random_state=1)
    logger.info("Training on %d flights", len(sample))
    model = lgb.train(PARAMS, lgb.Dataset(sample[INPUTS], sample["label"], categorical_feature=list(WHO)),
                      num_boost_round=2000,
                      valid_sets=[lgb.Dataset(stop[INPUTS], stop["label"])],
                      callbacks=[lgb.early_stopping(50, verbose=False)])

    p_valid, p_test = model.predict(valid[INPUTS]), model.predict(test[INPUTS])
    threshold = best_threshold(valid["label"], p_valid)  # chosen on validation, test is only reported
    rows = [{"model": NAME, "split": f"validation {dp.VALID_YEAR}", **metrics(valid["label"], p_valid)},
            {"model": NAME, "split": f"test {dp.TEST_YEAR}", **metrics(test["label"], p_test)}]

    os.makedirs(output, exist_ok=True)
    model.save_model(os.path.join(output, "model.txt"))
    pd.DataFrame(rows).to_csv(os.path.join(output, "metrics.csv"), index=False)
    gain = pd.DataFrame({"feature": INPUTS, "importance": model.feature_importance("gain")})
    gain["importance"] /= gain["importance"].sum()
    gain.sort_values("importance", ascending=False).to_csv(os.path.join(output, "feature_importance.csv"), index=False)
    pd.read_csv(os.path.join(work, "offsets.csv")).to_csv(os.path.join(output, "offsets.csv"), index=False)
    with open(os.path.join(output, "model.txt"), "rb") as f:
        digest = hashlib.sha256(f.read()).hexdigest()[:8]
    meta = {
        "model": NAME, "version": f"{dt.datetime.now(dt.timezone.utc):%Y%m%d-%H%M%S}-{digest}", "threshold": threshold,
        "horizon_minutes": HORIZON, "lookback_minutes": LOOKBACK, "train_rows": len(sample),
        "trees": model.best_iteration, "inputs": INPUTS, "codes": codes,
    }
    with open(os.path.join(output, "meta.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2)
    print(pd.DataFrame(rows).to_string(index=False))
    print("trees:", model.best_iteration, "threshold:", threshold)
    print(gain.sort_values("importance", ascending=False).head(10).to_string(index=False))


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Train the delay model that knows the day so far")
    parser.add_argument("--master", help="Master dataset folder")
    parser.add_argument("--output", required=True, help="same_day/ folder of the ml.delay_prediction output")
    parser.add_argument("--work", help="Folder for the training inputs, several GB. Default: <output>/features")
    parser.add_argument("--train-rows", type=int, default=TRAIN_ROWS)
    parser.add_argument("--build-only", action="store_true")
    parser.add_argument("--train-only", action="store_true", help="The inputs are already in --work")
    args = parser.parse_args()
    work = args.work or os.path.join(args.output, "features")

    if args.build_only:
        spark = (
            SparkSession.builder.appName("aero-same-day-inputs")
            .config("spark.sql.shuffle.partitions", "200")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        build(spark, args.master, work)
        spark.stop()
        return
    if not args.train_only:
        if not args.master:
            parser.error("--master is required unless --train-only is set")
        # In its own process, so Spark's memory is free again for LightGBM
        subprocess.run([sys.executable, "-m", "ml.same_day", "--build-only", "--master", args.master,
                        "--output", args.output, "--work", work], check=True)
    train(work, args.output, args.train_rows)


if __name__ == "__main__":
    main()
