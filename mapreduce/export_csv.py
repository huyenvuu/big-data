"""Write the input of the MapReduce job: the columns it needs, as CSV in HDFS.

Hadoop Streaming hands the mapper plain text lines, so it cannot read the master dataset's
Parquet directly. This Spark job writes the chosen years as headerless CSV (an empty field
is a null), in the column order of mapreduce/mapper.py.

Usage (on the cluster, see k8s/mapreduce.sh):
  python -m mapreduce.export_csv --master hdfs://.../history --output hdfs://.../mr/input/flights_csv \
      --start-year 2024 --end-year 2024
"""

import argparse
import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from batch import fs

logger = logging.getLogger(__name__)

# NOTE [THỐNG NHẤT TÊN]: phải giống COLUMNS trong mapreduce/mapper.py
COLUMNS = ["FlightDate", "Reporting_Airline", "Origin", "Dest", "Cancelled", "Diverted",
           "DepDel15", "DepDelay", "CancellationCode"]


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Export flights as CSV for the MapReduce job")
    parser.add_argument("--master", default=fs.HDFS + "/history")
    parser.add_argument("--output", default=fs.HDFS + "/mr/input/flights_csv")
    parser.add_argument("--start-year", type=int, help="Default: the last year in the master dataset")
    parser.add_argument("--end-year", type=int, help="Default: the same as --start-year")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("aero-mr-export-csv").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    flights = spark.read.parquet(fs.join(args.master, "flights"))
    start = args.start_year or flights.agg(F.max("Year")).first()[0]
    end = args.end_year or start

    selected = flights.filter(F.col("Year").between(start, end)).select(
        F.date_format("FlightDate", "yyyy-MM-dd").alias("FlightDate"), *COLUMNS[1:]
    )
    # Blocks of about 128 MB: few large files, so the map tasks are not swamped by small ones
    selected.write.mode("overwrite").option("header", False).option("emptyValue", "").csv(args.output)
    logger.info("Wrote %d flights of %d-%d to %s", spark.read.csv(args.output).count(), start, end, args.output)
    spark.stop()


if __name__ == "__main__":
    main()
