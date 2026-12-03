import csv
import os

from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

load_dotenv()

# US domestic airports, generated from the batch layer by serving/export_airports.py
AIRPORTS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "us_airports.csv")


def load_us_airports(path=AIRPORTS_FILE):
    with open(path, newline="", encoding="utf-8") as f:
        return [row["airport"] for row in csv.DictReader(f)]


def keep_us_domestic(df: DataFrame, airports) -> DataFrame:
    """Keep flights that both leave from and arrive at a US airport."""
    return df.filter(
        col("departure.iata").isin(airports) & col("arrival.iata").isin(airports)
    )


def target_table():
    table = os.getenv("AVIATION_TABLE")
    if table:
        return table
    project = os.getenv("GCP_PROJECT_ID")
    if not project:
        raise RuntimeError("Set GCP_PROJECT_ID or AVIATION_TABLE")
    return f"{project}.aero_dataset.aviation_flights_us"


def write_to_bq(batch_df: DataFrame, batch_id):
    writer = batch_df.write.format("bigquery").option("table", target_table()).option(
        "writeMethod", "direct"
    )
    # The project that runs the job; the connector cannot always work it out itself
    project = os.getenv("GCP_PROJECT_ID")
    if project:
        writer = writer.option("parentProject", project)
    writer.mode("append").save()


def main():
    jar_path = "./jar"
    bq_jar = f"{jar_path}/spark-bigquery-with-dependencies_2.12-0.41.1.jar"
    key_path = "./.credentials.json"

    # Define the schema based on your example data
    schema = StructType(
        [
            StructField("flight_date", StringType()),
            StructField("flight_status", StringType()),
            StructField(
                "departure",
                StructType(
                    [
                        StructField("airport", StringType()),
                        StructField("timezone", StringType()),
                        StructField("iata", StringType()),
                        StructField("icao", StringType()),
                        StructField("terminal", StringType()),
                        StructField("gate", StringType()),
                        StructField("delay", IntegerType()),
                        StructField("scheduled", StringType()),
                        StructField("estimated", StringType()),
                        StructField("actual", StringType()),
                        StructField("estimated_runway", StringType()),
                        StructField("actual_runway", StringType()),
                    ]
                ),
            ),
            StructField(
                "arrival",
                StructType(
                    [
                        StructField("airport", StringType()),
                        StructField("timezone", StringType()),
                        StructField("iata", StringType()),
                        StructField("icao", StringType()),
                        StructField("terminal", StringType()),
                        StructField("gate", StringType()),
                        StructField("baggage", StringType()),
                        StructField("scheduled", StringType()),
                        StructField("delay", IntegerType()),
                        StructField("estimated", StringType()),
                        StructField("actual", StringType()),
                        StructField("estimated_runway", StringType()),
                        StructField("actual_runway", StringType()),
                    ]
                ),
            ),
            StructField(
                "airline",
                StructType(
                    [
                        StructField("name", StringType()),
                        StructField("iata", StringType()),
                        StructField("icao", StringType()),
                    ]
                ),
            ),
            StructField(
                "flight",
                StructType(
                    [
                        StructField("number", StringType()),
                        StructField("iata", StringType()),
                        StructField("icao", StringType()),
                        StructField("codeshared", StringType()),
                    ]
                ),
            ),
            StructField(
                "aircraft",
                StructType(
                    [
                        StructField("registration", StringType()),
                        StructField("iata", StringType()),
                        StructField("icao", StringType()),
                        StructField("icao24", StringType()),
                    ]
                ),
            ),
            StructField("live", StringType()),
        ]
    )

    builder = (
        SparkSession.builder.appName("AviationStackStream")
        .config("spark.ui.port", "4040")
        .config(
            "spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
        )
        .config("spark.jars", f"{bq_jar}")
    )
    # Without a key file the connector uses the machine's own service account
    if os.path.exists(key_path):
        builder = builder.config("credentialsFile", key_path)
    spark: SparkSession = builder.getOrCreate()

    # Read from Kafka
    df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
        .option("subscribe", "aviation.flights")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Convert binary value to String and Parse JSON.
    # ingested_at lets the serving layer pick the latest state of each flight.
    processed_df = (
        df.selectExpr("CAST(value AS STRING)", "timestamp AS ingested_at")
        .select(from_json(col("value"), schema).alias("data"), "ingested_at")
        .select("data.*", "ingested_at")
    )

    # The project covers US domestic flights only
    processed_df = keep_us_domestic(processed_df, load_us_airports())

    # Flatten nested fields (Example: Departure Airport)
    final_df = processed_df.withColumn("dept_airport", col("departure.airport"))

    # Start the stream
    print("Starting the stream...")

    query = (
        final_df.writeStream.foreachBatch(write_to_bq)
        .option("checkpointLocation", "/tmp/checkpoints/aviation_stack/")
        .start()
    )

    print("Streaming started...")

    query.awaitTermination()


if __name__ == "__main__":
    main()
