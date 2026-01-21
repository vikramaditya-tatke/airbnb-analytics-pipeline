from time import perf_counter

import pandas as pd
import polars as pl
from pyspark.sql import SparkSession

path = "data/ip_counts.csv"


def read_csv_spark():
    """Read and aggregate CSV using Spark.

    Creates Spark session, reads CSV, groups by Destination IP,
    sums Event Count, and shows top 20 results.

    Times execution and prints duration.
    """
    spark = SparkSession.builder.appName("GroupByExample").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    start = perf_counter()
    df = spark.read.csv(
        path,
        header=True,
        inferSchema=True,
    )
    df = df.select("Destination IP", "Event Count")

    grouped_df = (
        df.groupBy("Destination IP")
        .sum("Event Count")
        .withColumnRenamed("sum(Event Count)", "Total Events")
        .orderBy("Total Events", ascending=False)
    )
    grouped_df.show(20)
    stop = perf_counter()
    print(f"Reading a CSV using Spark took: {(stop - start)}")


def read_csv_polars():
    """Read and aggregate CSV using Polars.

    Uses lazy evaluation to read CSV, group by Destination IP,
    aggregate Event Count, and sort descending.

    Prints top 20 results.
    """
    df = pl.scan_csv(path)
    df = (
        df.group_by("Destination IP")
        .agg(pl.col("Event Count").sum().alias("Event Count"))
        .sort("Event Count", descending=True)
    )
    print(df.head(20).collect())


def read_csv_pandas():
    """Read and aggregate CSV using Pandas.

    Reads CSV into DataFrame, groups by Destination IP,
    sums Event Count, and sorts descending.

    Prints top 20 results.
    """
    df = pd.read_csv(path)
    df_grouped = (
        df.groupby("Destination IP")["Event Count"].sum().sort_values(ascending=False)
    )
    print(df_grouped.head(20))


if __name__ == "__main__":
    start = perf_counter()
    read_csv_pandas()
    stop = perf_counter()
    print(f"Reading a CSV using Pandas took: {(stop - start)}")

    start = perf_counter()
    read_csv_polars()
    stop = perf_counter()
    print(f"Reading a CSV using Polars took: {(stop - start)}")

    read_csv_spark()
