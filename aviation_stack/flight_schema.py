"""The flight message of the speed layer: schema, parsing and the US domestic filter.

Shared by spark_consumer.py (raw events to BigQuery) and streaming/window_stats.py
(windowed statistics), so both read the same messages the same way.
"""

import csv
import os

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

# US domestic airports, generated from the batch layer by serving/export_airports.py
AIRPORTS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "us_airports.csv")


def _struct(*fields):
    return StructType([StructField(f, StringType()) if isinstance(f, str) else StructField(*f) for f in fields])


_DELAY = ("delay", IntegerType())

# AviationStack /v1/flights, one flight per message
FLIGHT_SCHEMA = _struct(
    "flight_date",
    "flight_status",
    ("departure", _struct("airport", "timezone", "iata", "icao", "terminal", "gate", _DELAY,
                          "scheduled", "estimated", "actual", "estimated_runway", "actual_runway")),
    ("arrival", _struct("airport", "timezone", "iata", "icao", "terminal", "gate", "baggage",
                        "scheduled", _DELAY, "estimated", "actual", "estimated_runway", "actual_runway")),
    ("airline", _struct("name", "iata", "icao")),
    ("flight", _struct("number", "iata", "icao", "codeshared")),
    ("aircraft", _struct("registration", "iata", "icao", "icao24")),
    "live",
)


def load_us_airports(path=AIRPORTS_FILE):
    with open(path, newline="", encoding="utf-8") as f:
        return [row["airport"] for row in csv.DictReader(f)]


def parse_events(kafka_df: DataFrame) -> DataFrame:
    """Turn Kafka records (value, timestamp) into flight columns plus ingested_at."""
    return (
        kafka_df.selectExpr("CAST(value AS STRING) AS value", "timestamp AS ingested_at")
        .select(from_json(col("value"), FLIGHT_SCHEMA).alias("data"), "ingested_at")
        .select("data.*", "ingested_at")
    )


def keep_us_domestic(df: DataFrame, airports) -> DataFrame:
    """Keep flights that both leave from and arrive at a US airport."""
    return df.filter(
        col("departure.iata").isin(airports) & col("arrival.iata").isin(airports)
    )
