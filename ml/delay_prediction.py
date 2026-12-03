"""Predict, from the published schedule alone, whether a flight will arrive 15+ minutes late.

Only information known before departure is used: the schedule, and delay history from
earlier calendar years. For a target year Y the history is Y-3 to Y-1, so a flight's
own outcome (or anything later) never reaches its features.

Split by time: train on 2021-2022, choose on 2023, report on 2024.

Usage: python -m ml.delay_prediction --master /out/history --output /out/delay_model
"""

import argparse
import json
import logging
import os
import time

from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)

TRAIN_YEARS = [2021, 2022]
VALID_YEAR = 2023
TEST_YEAR = 2024
HISTORY_YEARS = 3
SMOOTHING = 100.0  # weight of the global rate when a group has little history
SEED = 42

# feature name -> columns that define the historical group
HISTORY_KEYS = {
    "airline_rate": ["Reporting_Airline"],
    "origin_rate": ["Origin"],
    "dest_rate": ["Dest"],
    "origin_hour_rate": ["Origin", "dep_hour"],
    "dest_hour_rate": ["Dest", "arr_hour"],
    "route_rate": ["Origin", "Dest"],
    "airline_origin_rate": ["Reporting_Airline", "Origin"],
    "flight_rate": ["Reporting_Airline", "Flight_Number_Reporting_Airline", "Origin", "Dest"],
}
# Day of month is left out on purpose: it mostly lets a model memorise the storm dates of the training years
CALENDAR = ["Month", "DayOfWeek", "dep_hour", "arr_hour"]
NUMERIC = ["Distance", "CRSElapsedTime", "origin_hour_departures", "dest_hour_arrivals"]
FEATURES = CALENDAR + NUMERIC + list(HISTORY_KEYS)


def prepare(flights):
    """Return completed flights with the schedule features."""
    flights = flights.withColumn("dep_hour", (F.col("CRSDepTime") / 100).cast("int") % 24).withColumn(
        "arr_hour", (F.col("CRSArrTime") / 100).cast("int") % 24
    )
    # How busy the schedule is. Counted before cancellations are removed: it is the plan.
    departures = flights.groupBy("FlightDate", "Origin", "dep_hour").agg(
        F.count("*").alias("origin_hour_departures")
    )
    arrivals = flights.groupBy("FlightDate", "Dest", "arr_hour").agg(F.count("*").alias("dest_hour_arrivals"))
    return (
        flights.join(departures, ["FlightDate", "Origin", "dep_hour"])
        .join(arrivals, ["FlightDate", "Dest", "arr_hour"])
        .filter((F.col("Cancelled") == 0) & (F.col("Diverted") == 0) & F.col("ArrDel15").isNotNull())
        .withColumn("label", F.col("ArrDel15"))
    )


def with_history(completed, year):
    """Flights of one year, with delay rates computed from the three years before it."""
    history = completed.filter(F.col("Year").between(year - HISTORY_YEARS, year - 1))
    overall = history.agg(F.avg("label")).first()[0]
    target = completed.filter(F.col("Year") == year)
    for name, keys in HISTORY_KEYS.items():
        rates = history.groupBy(*keys).agg(
            ((F.sum("label") + SMOOTHING * overall) / (F.count("*") + SMOOTHING)).alias(name)
        )
        target = target.join(rates, keys, "left").fillna(overall, subset=[name])
    return target.select("Year", "label", *FEATURES).fillna(0, subset=NUMERIC)


def logistic_pipeline():
    encoded = [f"{c}_onehot" for c in CALENDAR]
    return Pipeline(
        stages=[
            OneHotEncoder(inputCols=CALENDAR, outputCols=encoded, handleInvalid="keep"),
            VectorAssembler(inputCols=NUMERIC + list(HISTORY_KEYS), outputCol="numeric"),
            StandardScaler(inputCol="numeric", outputCol="scaled", withMean=False),
            VectorAssembler(inputCols=encoded + ["scaled"], outputCol="features"),
            LogisticRegression(maxIter=50, regParam=1e-4),
        ]
    )


def boosted_trees_pipeline():
    return Pipeline(
        stages=[
            VectorAssembler(inputCols=FEATURES, outputCol="features"),
            GBTClassifier(maxIter=60, maxDepth=6, stepSize=0.1, subsamplingRate=0.7, maxBins=64, seed=SEED),
        ]
    )


def evaluate(scored):
    """Metrics of a frame with label and p (predicted probability of delay)."""
    scored = scored.select("label", "p").persist(StorageLevel.MEMORY_AND_DISK)
    as_raw = scored.withColumn("rawPrediction", F.col("p"))
    auc = BinaryClassificationEvaluator(metricName="areaUnderROC", numBins=2000).evaluate(as_raw)
    pr = BinaryClassificationEvaluator(metricName="areaUnderPR", numBins=2000).evaluate(as_raw)
    clipped = F.least(F.greatest(F.col("p"), F.lit(1e-9)), F.lit(1 - 1e-9))
    row = scored.agg(
        F.count("*").alias("flights"),
        F.avg("label").alias("delay_rate"),
        F.avg((F.col("p") - F.col("label")) ** 2).alias("brier"),
        F.avg(-(F.col("label") * F.log(clipped) + (1 - F.col("label")) * F.log(1 - clipped))).alias("log_loss"),
    ).first()
    cut = scored.approxQuantile("p", [0.9], 0.001)[0]
    top = scored.filter(F.col("p") >= cut).agg(F.avg("label")).first()[0]
    scored.unpersist()
    return {
        "flights": row["flights"],
        "delay_rate": row["delay_rate"],
        "roc_auc": auc,
        "pr_auc": pr,
        "brier": row["brier"],
        "log_loss": row["log_loss"],
        "top10pct_delay_rate": top,
        "top10pct_lift": top / row["delay_rate"],
    }


def probability(model, frame):
    return model.transform(frame).withColumn("p", vector_to_array("probability")[1])


def threshold_table(scored):
    rows = []
    scored = scored.select("label", "p").persist(StorageLevel.MEMORY_AND_DISK)
    for threshold in (0.15, 0.2, 0.25, 0.3, 0.35, 0.4, 0.5):
        r = scored.agg(
            F.sum(F.when((F.col("p") >= threshold) & (F.col("label") == 1), 1).otherwise(0)).alias("tp"),
            F.sum(F.when(F.col("p") >= threshold, 1).otherwise(0)).alias("flagged"),
            F.sum("label").alias("positives"),
            F.count("*").alias("n"),
        ).first()
        precision = r["tp"] / r["flagged"] if r["flagged"] else 0.0
        recall = r["tp"] / r["positives"]
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        rows.append(
            {"threshold": threshold, "flagged_share": r["flagged"] / r["n"], "precision": precision, "recall": recall, "f1": f1}
        )
    scored.unpersist()
    return rows


def calibration_table(scored):
    return (
        scored.withColumn("bin", F.least((F.col("p") * 20).cast("int"), F.lit(19)))
        .groupBy("bin")
        .agg(F.count("*").alias("flights"), F.avg("p").alias("predicted"), F.avg("label").alias("observed"))
        .orderBy("bin")
        .toPandas()
    )


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Flight delay prediction with Spark MLlib")
    parser.add_argument("--master", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--train-rows", type=int, default=1_500_000, help="Size of the training sample")
    args = parser.parse_args()
    os.makedirs(args.output, exist_ok=True)

    import pandas as pd

    spark = (
        SparkSession.builder.appName("aero-delay-model")
        .config("spark.sql.shuffle.partitions", "96")
        # Boosting runs thousands of stages; keeping their UI history filled the driver heap
        .config("spark.ui.enabled", "false")
        .config("spark.ui.retainedJobs", "50")
        .config("spark.ui.retainedStages", "50")
        .config("spark.sql.ui.retainedExecutions", "5")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark.sparkContext.setCheckpointDir(os.path.join("/tmp", "aero-delay-checkpoints"))

    first = min(TRAIN_YEARS) - HISTORY_YEARS
    flights = spark.read.parquet(os.path.join(args.master, "flights")).filter(F.col("Year").between(first, TEST_YEAR))
    completed = prepare(flights).persist(StorageLevel.DISK_ONLY)

    # Features are written to disk once, so training does not repeat the joins
    features_dir = os.path.join(args.output, "features")
    for year in TRAIN_YEARS + [VALID_YEAR, TEST_YEAR]:
        path = os.path.join(features_dir, str(year))
        if not os.path.exists(os.path.join(path, "_SUCCESS")):
            logger.info("Building features for %d", year)
            with_history(completed, year).write.mode("overwrite").parquet(path)
    completed.unpersist()

    def load(*years):
        return spark.read.parquet(*[os.path.join(features_dir, str(y)) for y in years])

    available = load(*TRAIN_YEARS).count()
    fraction = min(1.0, args.train_rows / available)
    train = load(*TRAIN_YEARS).sample(fraction=fraction, seed=SEED).repartition(24).persist(StorageLevel.MEMORY_AND_DISK)
    valid, test = load(VALID_YEAR), load(TEST_YEAR)
    train_rows = train.count()
    train_rate = train.agg(F.avg("label")).first()[0]
    logger.info("Training on %d of %d flights, delay rate %.3f", train_rows, available, train_rate)

    results, scorers = [], {}
    scorers["Always the average rate"] = lambda f: f.withColumn("p", F.lit(float(train_rate)))
    scorers["History of airport and hour only"] = lambda f: f.withColumn("p", F.col("origin_hour_rate"))
    models = {}
    for name, builder in (("Logistic regression", logistic_pipeline), ("Gradient boosted trees", boosted_trees_pipeline)):
        started = time.time()
        models[name] = builder().fit(train)
        logger.info("%s trained in %.0f s", name, time.time() - started)
        scorers[name] = lambda f, m=models[name]: probability(m, f)
    train.unpersist()

    for name, score in scorers.items():
        for split, frame in (("validation 2023", valid), ("test 2024", test)):
            metrics = evaluate(score(frame))
            results.append({"model": name, "split": split, **metrics})
            logger.info("%s, %s: AUC %.4f", name, split, metrics["roc_auc"])
    results = pd.DataFrame(results)

    # Everything below is chosen on 2023; 2024 is only reported
    validation = results[(results["split"] == "validation 2023") & results["model"].isin(list(models))]
    best = validation.loc[validation["roc_auc"].idxmax(), "model"]

    # Saved before the threshold tables, so a failure there does not lose the training
    results.to_csv(os.path.join(args.output, "metrics.csv"), index=False)
    trees = models["Gradient boosted trees"].stages[-1]
    importance = pd.DataFrame({"feature": FEATURES, "importance": trees.featureImportances.toArray()})
    importance.sort_values("importance", ascending=False).to_csv(
        os.path.join(args.output, "feature_importance.csv"), index=False
    )
    models[best].write().overwrite().save(os.path.join(args.output, "model"))

    valid_thresholds = pd.DataFrame(threshold_table(scorers[best](valid)))
    chosen = float(valid_thresholds.loc[valid_thresholds["f1"].idxmax(), "threshold"])
    test_scored = scorers[best](test).persist(StorageLevel.MEMORY_AND_DISK)
    test_thresholds = pd.DataFrame(threshold_table(test_scored))
    valid_thresholds.to_csv(os.path.join(args.output, "thresholds_validation.csv"), index=False)
    test_thresholds.to_csv(os.path.join(args.output, "thresholds_test.csv"), index=False)
    calibration_table(test_scored).to_csv(os.path.join(args.output, "calibration_test.csv"), index=False)

    with open(os.path.join(args.output, "run_info.json"), "w", encoding="utf-8") as f:
        json.dump(
            {
                "train_years": TRAIN_YEARS,
                "train_rows": train_rows,
                "train_rows_available": available,
                "validation_year": VALID_YEAR,
                "test_year": TEST_YEAR,
                "history_years": HISTORY_YEARS,
                "best_model": best,
                "threshold": chosen,
            },
            f,
            indent=2,
        )
    print(results.to_string(index=False))
    print("best:", best, "threshold:", chosen)
    print(test_thresholds.to_string(index=False))
    print(importance.sort_values("importance", ascending=False).to_string(index=False))
    spark.stop()


if __name__ == "__main__":
    main()
