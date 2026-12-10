import os

from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col

from flight_schema import keep_us_domestic, load_us_airports, parse_events

load_dotenv()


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

    builder = (
        SparkSession.builder.appName("AviationStackStream")
        .config("spark.ui.port", "4040")
        .config(
            "spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4"
        )
    )
    if os.path.exists(bq_jar):
        builder = builder.config("spark.jars", bq_jar)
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

    # ingested_at lets the serving layer pick the latest state of each flight
    processed_df = parse_events(df)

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
