"""Elasticsearch as a second serving store of the speed layer, for Kibana.

Each row is written with an id made from its key, so writing a window or a prediction again
replaces the document: a micro-batch that Spark repeats after a failure adds nothing.
Needs the jar org.elasticsearch:elasticsearch-spark-30_2.12 (8.19.25) on the Spark classpath.
The index templates (field types) are in elasticsearch/templates/, applied by elasticsearch/setup.sh.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

# index -> the columns that identify a document
INDICES = {
    "aero-airport-windows": ["origin", "window_start"],
    "aero-airline-windows": ["airline", "window_start"],
    "aero-alerts": ["origin", "window_start"],
    "aero-delay-predictions": ["flight_date", "flight", "origin"],
}
# streaming.window_stats query name -> index
WINDOW_INDEX = {"airport_windows": "aero-airport-windows", "airline_windows": "aero-airline-windows",
                "alerts": "aero-alerts"}


def with_doc_id(rows: DataFrame, index: str) -> DataFrame:
    return rows.withColumn("doc_id", F.concat_ws("|", *[F.col(c).cast("string") for c in INDICES[index]]))


def options(address: str):
    """Connector settings for host:port. wan.only: talk to that address only, as the pods' own addresses are not reachable."""
    host, _, port = address.partition(":")
    return {"es.nodes": host, "es.port": port or "9200", "es.nodes.wan.only": "true"}


def without_decimals(rows: DataFrame) -> DataFrame:
    """The connector cannot write decimals, which the batch views' averages of 1.0 and 0.0 are."""
    return rows.select([F.col(f.name).cast("double").alias(f.name) if isinstance(f.dataType, DecimalType)
                        else F.col(f.name) for f in rows.schema])


def to_elasticsearch(rows: DataFrame, index: str, address: str):
    """Upsert rows into index; address is host:port."""
    (
        with_doc_id(without_decimals(rows), index).write.format("org.elasticsearch.spark.sql")
        .options(**options(address))
        .option("es.mapping.id", "doc_id")
        .option("es.mapping.exclude", "doc_id")
        .option("es.write.operation", "upsert")
        .mode("append")
        .save(index)
    )


def from_elasticsearch(spark: SparkSession, index: str, address: str) -> DataFrame:
    """Every document of index, as a DataFrame (dates come back as timestamps)."""
    return spark.read.format("org.elasticsearch.spark.sql").options(**options(address)).load(index)
