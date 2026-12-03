import argparse

from pyspark.sql import SparkSession


def parse_args():
    parser = argparse.ArgumentParser(description="Merge many Parquet files into one")
    parser.add_argument("--input", default="gs://aero_data/full_data_new.parquet/",
                        help="Folder containing multiple parquet files")
    parser.add_argument("--output", default="gs://aero_data/full_data_new_merged.parquet",
                        help="Destination for the merged parquet, must differ from --input")
    return parser.parse_args()


def check_paths(spark, input_path, output_path):
    """Refuse overlapping paths: overwriting the output would delete the input."""
    def qualify(path):
        hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
        fs = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
        return fs.makeQualified(hadoop_path).toString().rstrip("/") + "/"

    source, target = qualify(input_path), qualify(output_path)
    if source.startswith(target) or target.startswith(source):
        raise ValueError(f"Input and output paths overlap: {input_path} and {output_path}")


def main():
    args = parse_args()
    spark = SparkSession.builder \
        .appName("MergeParquetFiles") \
        .getOrCreate()
    
    print("=" * 50)
    print("Starting Parquet Merge Job")
    print("=" * 50)
    
    input_path = args.input
    output_path = args.output

    try:
        check_paths(spark, input_path, output_path)
        print(f"Reading parquet files from: {input_path}")
        
        # Read all parquet files from the folder
        df = spark.read.parquet(input_path)
        
        print(f"Total rows: {df.count()}")
        print("\nSchema:")
        df.printSchema()
        
        # Write to a single parquet file (or small number of partitions)
        print(f"\nWriting merged parquet to: {output_path}")
        
        # Option 1: Single file (use coalesce(1))
        df.coalesce(1) \
            .write \
            .mode("overwrite") \
            .parquet(output_path)
        
        # Option 2: Multiple files but fewer partitions (use repartition)
        # df.repartition(4) \
        #     .write \
        #     .mode("overwrite") \
        #     .parquet(output_path)
        
        print("=" * 50)
        print("Parquet merge completed successfully!")
        print("=" * 50)
        
    except Exception as e:
        print(f"Error occurred: {e}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()