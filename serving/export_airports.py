"""Write the airport list of the batch layer to aviation_stack/us_airports.csv for the speed layer.

Usage: python -m serving.export_airports --serving /out/serving --output /out/us_airports.csv
"""

import argparse
import csv
import os

import pyarrow.parquet as pq


def main():
    parser = argparse.ArgumentParser(description="Export the US domestic airport list")
    parser.add_argument("--serving", required=True, help="Output folder of serving.local_serving")
    parser.add_argument("--output", default="aviation_stack/us_airports.csv")
    args = parser.parse_args()

    table = pq.read_table(os.path.join(args.serving, "batch_airport"))
    airports = sorted(table["airport"].to_pylist())
    with open(args.output, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["airport"])
        writer.writerows([a] for a in airports)
    print(f"{len(airports)} airports written to {args.output}")


if __name__ == "__main__":
    main()
