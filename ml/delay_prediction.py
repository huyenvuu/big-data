"""Predict, from the published schedule alone, whether a flight will arrive 15+ minutes late.

Only information known before departure is used: the schedule, and delay history from
earlier calendar years. For a target year Y the history is Y-3 to Y-1, so a flight's
own outcome (or anything later) never reaches its features.

Split by time: train on 2021-2022, choose on 2023, report on 2024.

Besides the Spark model (<output>/model), the logistic regression is exported to <output>/portable
(see ml/portable.py), with lookup tables from the latest three complete years, so it can score a
flight without Spark. <output>/portable/by_year/<Y> holds the same tables for scoring flights of
year Y from the three years before it, as the training did; ml.score_stream picks one per flight.

Usage: python -m ml.delay_prediction --master /out/history --output /out/delay_model
"""

import argparse
import hashlib
import json
import logging
import os
import tempfile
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


def with_hours(flights):
    return flights.withColumn("dep_hour", (F.col("CRSDepTime") / 100).cast("int") % 24).withColumn(
        "arr_hour", (F.col("CRSArrTime") / 100).cast("int") % 24
    )


def history_rate(overall, name):
    """Delay rate of a group, pulled towards the overall rate when the group is small."""
    return ((F.sum("label") + SMOOTHING * overall) / (F.count("*") + SMOOTHING)).alias(name)


def prepare(flights):
    """Return completed flights with the schedule features."""
    flights = with_hours(flights)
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
        rates = history.groupBy(*keys).agg(history_rate(overall, name))
        target = target.join(rates, keys, "left").fillna(overall, subset=[name])
    return target.select("Year", "label", *FEATURES).fillna(0, subset=NUMERIC)


def full_years(flights):
    """Calendar years with all twelve months in the master dataset."""
    counted = flights.groupBy("Year").agg(F.countDistinct("Month").alias("months")).filter("months = 12")
    return sorted(r["Year"] for r in counted.collect())


def lookup_tables(flights, completed, years):
    """What ml.portable needs besides the coefficients, from the flights of the given years.

    Returns (overall delay rate, {file name in the portable folder: pandas frame}).
    """
    first, last = years
    history = completed.filter(F.col("Year").between(first, last))
    overall = history.agg(F.avg("label")).first()[0]
    tables = {}
    for name, keys in HISTORY_KEYS.items():
        tables[f"history/{name}.csv"] = (
            history.groupBy(*keys).agg(history_rate(overall, name)).withColumnRenamed(name, "rate").toPandas()
        )
    # The plan, cancellations included, as prepare() counts how busy an hour is
    plan = with_hours(flights).filter(F.col("Year").between(first, last))
    tables["routes.csv"] = plan.groupBy("Origin", "Dest").agg(
        F.avg("Distance").alias("Distance"), F.avg("CRSElapsedTime").alias("CRSElapsedTime")
    ).toPandas()
    # On a day the hour is used at all, as in training every flight counts its own hour
    tables["origin_hour.csv"] = plan.groupBy("Origin", "dep_hour").agg(
        (F.count("*") / F.countDistinct("FlightDate")).alias("departures")
    ).toPandas()
    tables["dest_hour.csv"] = plan.groupBy("Dest", "arr_hour").agg(
        (F.count("*") / F.countDistinct("FlightDate")).alias("arrivals")
    ).toPandas()
    return overall, tables


def portable_spec(model):
    """Intercept and coefficients of a fitted logistic_pipeline(), keyed by input as ml.portable reads them."""
    encoder, numeric, scaler, assembler, regression = model.stages
    assert assembler.getInputCols() == list(encoder.getOutputCols()) + [scaler.getOutputCol()]
    coefficients = regression.coefficients.toArray()
    spec = {"intercept": float(regression.intercept), "categorical": {}, "numeric": {}}
    offset = 0
    keep, drop_last = encoder.getHandleInvalid() == "keep", encoder.getDropLast()
    for column, size in zip(encoder.getInputCols(), encoder.categorySizes):
        # Value i has slot i. With handleInvalid=keep an extra last slot is for unseen values, and
        # dropLast drops the last slot: an unseen value then has no coefficient, as in ml.portable
        width = size + int(keep) - int(drop_last)
        spec["categorical"][column] = {str(i): float(coefficients[offset + i]) for i in range(min(width, size))}
        offset += width
    std = scaler.std.toArray()
    for i, column in enumerate(numeric.getInputCols()):
        spec["numeric"][column] = {"coef": float(coefficients[offset + i]), "scale": float(std[i])}
    assert offset + len(std) == len(coefficients)
    return spec


def write_portable(folder, spec, sets, about):
    """Write the portable model. sets: {target year: (history years, overall rate, tables)}.

    The folder's own tables are those of the latest target year; by_year/<Y> holds every set.
    """
    def write_tables(where, tables):
        for name, frame in tables.items():
            path = os.path.join(where, name)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            frame.to_csv(path, index=False)

    for year, (years, overall, tables) in sets.items():
        where = os.path.join(folder, "by_year", str(year))
        write_tables(where, tables)
        with open(os.path.join(where, "set.json"), "w", encoding="utf-8") as f:
            json.dump({"target_year": year, "history_years": list(years), "overall_rate": overall}, f)
    latest = max(sets)
    years, overall, tables = sets[latest]
    write_tables(folder, tables)
    with open(os.path.join(folder, "model.json"), "w", encoding="utf-8") as f:
        json.dump({**about, "target_year": latest, "history_years": list(years), "overall_rate": overall, **spec},
                  f, indent=1)


def version_of(spec):
    digest = hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest()[:8]
    return f"{time.strftime('%Y%m%d-%H%M%S', time.gmtime())}-{digest}"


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
    # TMPDIR moves it: on some systems /tmp is a small memory-backed file system
    spark.sparkContext.setCheckpointDir(os.path.join(tempfile.gettempdir(), "aero-delay-checkpoints"))

    first = min(TRAIN_YEARS) - HISTORY_YEARS
    # Years after TEST_YEAR only feed the portable tables; with_history() reads its own years
    flights = spark.read.parquet(os.path.join(args.master, "flights")).filter(F.col("Year") >= first)
    complete = set(full_years(flights))
    completed = prepare(flights).persist(StorageLevel.DISK_ONLY)

    # Features are written to disk once, so training does not repeat the joins
    features_dir = os.path.join(args.output, "features")
    for year in TRAIN_YEARS + [VALID_YEAR, TEST_YEAR]:
        path = os.path.join(features_dir, str(year))
        if not os.path.exists(os.path.join(path, "_SUCCESS")):
            logger.info("Building features for %d", year)
            with_history(completed, year).write.mode("overwrite").parquet(path)
    # Lookup tables to score flights of the test year onwards, each from the three complete years before it
    lookup_sets = {}
    for year in range(TEST_YEAR, max(complete) + 2):
        years = (year - HISTORY_YEARS, year - 1)
        if all(y in complete for y in range(years[0], years[1] + 1)):
            logger.info("Lookup tables for %d from %d-%d", year, *years)
            lookup_sets[year] = (years, *lookup_tables(flights, completed, years))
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

    # The portable model is always the logistic regression, which ml.portable can score without Spark
    portable = "Logistic regression"
    spec = portable_spec(models[portable])
    version = version_of(spec)
    if best == portable:
        portable_threshold = chosen
    else:
        table = pd.DataFrame(threshold_table(scorers[portable](valid)))
        portable_threshold = float(table.loc[table["f1"].idxmax(), "threshold"])
    write_portable(
        os.path.join(args.output, "portable"),
        spec,
        lookup_sets,
        {"model": portable, "best_model": best, "version": version, "threshold": portable_threshold,
         "train_years": TRAIN_YEARS},
    )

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
                "version": version,
                "portable_model": portable,
                "portable_target_years": sorted(lookup_sets),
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
