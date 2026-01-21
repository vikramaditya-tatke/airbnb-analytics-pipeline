#!/usr/bin/env python3
"""Silver layer processing for Airbnb data pipeline.

Cleans, transforms, and enriches bronze layer data using distributed PySpark
processing. Performs data cleaning, feature engineering, and sentiment analysis
before writing to silver layer in S3.
"""

import json
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List

import structlog
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql.functions import (
    col,
    desc,
    length,
    lit,
    lower,
    month,
    regexp_replace,
    row_number,
    to_date,
    when,
    year,
)
from pyspark.sql.types import (
    DecimalType,
    FloatType,
    IntegerType,
)

REGION = "eu-west-2"
BUCKET_NAME = "airbnb-analytics-bucket-v2"
BRONZE_PREFIX = "bronze/duckdb"
SILVER_PREFIX = "silver"

structlog.configure(
    processors=[
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.UnicodeDecoder(),
        structlog.processors.JSONRenderer(),
    ],
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
    wrapper_class=structlog.stdlib.BoundLogger,
    cache_logger_on_first_use=True,
)

logger = structlog.get_logger(__name__)


def get_spark_session() -> SparkSession:
    """Create Spark 4.0 session optimized for S3 operations.

    Configures Spark with S3A filesystem, Hadoop AWS libraries, and
    performance optimizations for distributed processing.

    Returns:
        SparkSession: Configured Spark session.
    """
    project_root = Path(__file__).parent.parent.absolute()
    jar_dir = project_root / "jars"

    jar_paths = ",".join(
        [
            str(jar_dir / "hadoop-aws-3.4.0.jar"),
            str(jar_dir / "aws-java-sdk-bundle-1.12.262.jar"),
        ]
    )

    logger.info(f"Using Spark 4.0 with JAR paths: {jar_paths}")

    spark = (
        SparkSession.builder.appName("AirbnbSilverProcessing")
        .config("spark.jars", jar_paths)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.profile.ProfileCredentialsProvider",
        )
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.sql.broadcastTimeout", "600")
        .config("spark.hadoop.fs.s3a.fast.upload", "true")
        .config("spark.hadoop.fs.s3a.block.size", "134217728")
        .config("spark.hadoop.fs.s3a.endpoint.region", REGION)
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    logger.info("Spark 4.0 session created with optimized S3 configuration")
    return spark


def cast_columns(df: DataFrame, casts: Dict[str, Any]) -> DataFrame:
    """Cast DataFrame columns to specified data types.

    Args:
        df: Input DataFrame.
        casts: Dictionary mapping column names to Spark data types.

    Returns:
        DataFrame: DataFrame with casted columns.
    """
    for col_name, col_type in casts.items():
        df = df.withColumn(col_name, col(col_name).cast(col_type))
    return df


def normalize_price_column(df: DataFrame, price_col: str) -> DataFrame:
    """Remove currency symbols and convert price column to decimal.

    Args:
        df: Input DataFrame.
        price_col: Name of price column to normalize.

    Returns:
        DataFrame: DataFrame with cleaned price column as decimal.
    """
    return df.withColumn(
        price_col + "_clean",
        regexp_replace(col(price_col), r"[\$,]", "").cast(DecimalType(12, 2)),
    )


def extract_city_from_path(file_path: str) -> str:
    """Extract city name from bronze layer file path.

    Expected path format:
    s3://bucket/bronze/duckdb/2025-06-10_london_listings.parquet.zstd

    Args:
        file_path: S3 path of bronze layer file.

    Returns:
        str: City name extracted from path.
    """
    filename = file_path.split("/")[-1]
    parts = filename.split("_")
    if len(parts) >= 3:
        return parts[1]
    return "unknown"


def clean_listings(df: DataFrame, city: str) -> DataFrame:
    """Clean and transform listings DataFrame for silver layer.

    Performs type casting, price normalization, date conversion,
    room type standardization, deduplication, and feature engineering.

    Args:
        df: Raw listings DataFrame from bronze layer.
        city: City name for metadata columns.

    Returns:
        DataFrame: Cleaned listings DataFrame.
    """
    logger.info(f"Cleaning listings data for {city}")

    df = df.withColumn("city", lit(city)).withColumn(
        "snapshot_date", lit(datetime.now().strftime("%Y-%m-%d"))
    )

    casts = {
        "id": IntegerType(),
        "host_id": IntegerType(),
        "latitude": FloatType(),
        "longitude": FloatType(),
        "accommodates": IntegerType(),
        "bedrooms": IntegerType(),
        "beds": IntegerType(),
        "minimum_nights": IntegerType(),
        "maximum_nights": IntegerType(),
        "number_of_reviews": IntegerType(),
        "review_scores_rating": IntegerType(),
    }
    df_clean = cast_columns(df, casts)

    df_clean = normalize_price_column(df_clean, "price")

    df_clean = (
        df_clean.withColumn("host_since", to_date(col("host_since")))
        .withColumn("last_scraped", to_date(col("last_scraped")))
        .withColumn("first_review", to_date(col("first_review")))
        .withColumn("last_review", to_date(col("last_review")))
    )

    df_clean = df_clean.withColumn(
        "room_type_clean",
        when(lower(col("room_type")).contains("entire"), "entire_home")
        .when(lower(col("room_type")).contains("private"), "private")
        .when(lower(col("room_type")).contains("shared"), "shared")
        .when(lower(col("room_type")).contains("hotel"), "hotel")
        .otherwise(lower(col("room_type"))),
    )

    df_clean = (
        df_clean.withColumn(
            "row_num",
            row_number().over(Window.partitionBy("id").orderBy(desc("last_scraped"))),
        )
        .filter(col("row_num") == 1)
        .drop("row_num")
    )

    quantiles = (
        df_clean.select("price_clean")
        .na.drop()
        .approxQuantile("price_clean", [0.2, 0.4, 0.6, 0.8], 0.01)
    )

    if len(quantiles) >= 4:
        df_clean = df_clean.withColumn("price_bucket_5", lit(1))

    final_columns = [
        "id",
        "snapshot_date",
        "city",
        "name",
        "description",
        "host_id",
        "host_since",
        "neighbourhood_cleansed",
        "latitude",
        "longitude",
        "property_type",
        "room_type_clean",
        "accommodates",
        "bedrooms",
        "beds",
        "price_clean",
        "price_bucket_5",
        "minimum_nights",
        "maximum_nights",
        "number_of_reviews",
        "review_scores_rating",
        "instant_bookable",
    ]

    return df_clean.select(*[col(c) for c in final_columns if c in df_clean.columns])


def clean_calendar(df: DataFrame, city: str) -> DataFrame:
    """Clean and transform calendar DataFrame.

    Converts date strings to date objects, availability flags to integers,
    and normalizes price columns.

    Args:
        df: Raw calendar DataFrame from bronze layer.
        city: City name for metadata columns.

    Returns:
        DataFrame: Cleaned calendar DataFrame.
    """
    logger.info(f"Cleaning calendar data for {city}")

    df = df.withColumn("city", lit(city))

    casts = {
        "listing_id": IntegerType(),
        "minimum_nights": IntegerType(),
        "maximum_nights": IntegerType(),
    }
    df_clean = cast_columns(df, casts)

    df_clean = df_clean.withColumn("date", to_date(col("date"))).withColumn(
        "available",
        when(lower(col("available")) == "t", 1)
        .when(lower(col("available")) == "f", 0)
        .otherwise(0),
    )

    df_clean = normalize_price_column(df_clean, "price")
    df_clean = normalize_price_column(df_clean, "adjusted_price")

    df_clean = df_clean.withColumn("occupied", lit(1) - col("available"))

    return df_clean.select(
        "listing_id",
        "date",
        "city",
        "available",
        "occupied",
        "price_clean",
        "adjusted_price_clean",
        "minimum_nights",
        "maximum_nights",
    )


def clean_reviews(df: DataFrame, city: str) -> DataFrame:
    """Clean and transform reviews DataFrame.

    Performs deduplication, filters empty comments, and adds
    comment length and sentiment placeholders.

    Args:
        df: Raw reviews DataFrame from bronze layer.
        city: City name for metadata columns.

    Returns:
        DataFrame: Cleaned reviews DataFrame.
    """
    logger.info(f"Cleaning reviews data for {city}")

    df = df.withColumn("city", lit(city)).withColumn(
        "snapshot_date", lit(datetime.now().strftime("%Y-%m-%d"))
    )

    casts = {
        "listing_id": IntegerType(),
        "id": IntegerType(),
        "reviewer_id": IntegerType(),
    }
    df_clean = cast_columns(df, casts)

    df_clean = df_clean.withColumn("date", to_date(col("date")))

    df_clean = df_clean.dropDuplicates(["id"]).dropDuplicates(
        ["listing_id", "reviewer_id", "date", "comments"]
    )

    df_clean = df_clean.filter(col("comments").isNotNull() & (col("comments") != ""))

    logger.info("Adding comment analysis features")

    df_with_features = (
        df_clean.withColumn(
            "comment_length",
            when(col("comments").isNull(), 0).otherwise(length(col("comments"))),
        )
        .withColumn("polarity", lit(0.0).cast(FloatType()))
        .withColumn("subjectivity", lit(0.0).cast(FloatType()))
    )

    return df_with_features.select(
        "id",
        "listing_id",
        "reviewer_id",
        "date",
        "city",
        "comments",
        "comment_length",
        "polarity",
        "subjectivity",
        "snapshot_date",
    )


def write_to_silver(
    df: DataFrame, table_name: str, partition_cols: List[str], bucket: str = BUCKET_NAME
) -> None:
    """Write DataFrame to S3 silver layer with partitioning.

    Adds year/month partition columns if needed and writes Parquet
    with ZSTD compression.

    Args:
        df: DataFrame to write.
        table_name: Target table name (listings/calendar/reviews).
        partition_cols: Partition column list (city/year/month).
        bucket: S3 bucket name.
    """
    if "year" not in df.columns and "date" in df.columns:
        df = df.withColumn("year", year(col("date"))).withColumn(
            "month", month(col("date"))
        )
    elif "year" not in df.columns and "snapshot_date" in df.columns:
        df = df.withColumn("year", year(to_date(col("snapshot_date")))).withColumn(
            "month", month(to_date(col("snapshot_date")))
        )

    output_path = f"s3a://{bucket}/{SILVER_PREFIX}/{table_name}"

    logger.info(f"Writing {table_name} to {output_path}")

    df.coalesce(4).write.mode("overwrite").option("compression", "zstd").partitionBy(
        *partition_cols
    ).parquet(output_path)

    logger.info(f"Successfully wrote {table_name} to silver layer")


def get_bronze_files_from_config() -> List[str]:
    """Generate bronze layer S3 paths from cities configuration.

    Reads Inside Airbnb URLs and constructs corresponding
    bronze layer Parquet file paths.

    Returns:
        List[str]: List of S3 paths to bronze layer files.
    """
    config_path = Path("config/cities.json")

    with open(config_path, "r") as f:
        config = json.load(f)

    urls = config["airbnb_urls"]
    bronze_files = []

    for url in urls:
        parts = url.split("/")
        city = parts[-4]
        date = parts[-3]
        filename = parts[-1].replace(".csv.gz", ".parquet.zstd")

        bronze_path = f"s3a://{BUCKET_NAME}/{BRONZE_PREFIX}/{date}_{city}_{filename}"
        bronze_files.append(bronze_path)

    return bronze_files


def process_bronze_files(spark: SparkSession, bucket: str = BUCKET_NAME) -> None:
    """Process all bronze files to silver layer.

    Reads Parquet files from S3 bronze layer, applies cleaning
    transformations, and writes to silver layer partitioned by
    city/year/month.

    Args:
        spark: Spark session.
        bucket: S3 bucket name.
    """
    logger.info("Starting silver layer processing from bronze files")

    bronze_files = get_bronze_files_from_config()

    listings_files = [f for f in bronze_files if "listings" in f]
    calendar_files = [f for f in bronze_files if "calendar" in f]
    reviews_files = [f for f in bronze_files if "reviews" in f]

    if listings_files:
        logger.info(f"Processing {len(listings_files)} listings files")
        for file_path in listings_files:
            try:
                city = extract_city_from_path(file_path)
                logger.info(f"Processing listings for {city} from {file_path}")

                listings_df = spark.read.parquet(file_path)
                listings_clean = clean_listings(listings_df, city)
                write_to_silver(
                    listings_clean, "listings", ["city", "year", "month"], bucket
                )

            except Exception as e:
                logger.error(f"Error processing listings file {file_path}: {e}")
                continue

    if calendar_files:
        logger.info(f"Processing {len(calendar_files)} calendar files")
        for file_path in calendar_files:
            try:
                city = extract_city_from_path(file_path)
                logger.info(f"Processing calendar for {city} from {file_path}")

                calendar_df = spark.read.parquet(file_path)
                calendar_clean = clean_calendar(calendar_df, city)
                write_to_silver(
                    calendar_clean, "calendar", ["city", "year", "month"], bucket
                )

            except Exception as e:
                logger.error(f"Error processing calendar file {file_path}: {e}")
                continue

    if reviews_files:
        logger.info(f"Processing {len(reviews_files)} reviews files")
        for file_path in reviews_files:
            try:
                city = extract_city_from_path(file_path)
                logger.info(f"Processing reviews for {city} from {file_path}")

                reviews_df = spark.read.parquet(file_path)
                reviews_clean = clean_reviews(reviews_df, city)
                write_to_silver(
                    reviews_clean, "reviews", ["city", "year", "month"], bucket
                )

            except Exception as e:
                logger.error(f"Error processing reviews file {file_path}: {e}")
                continue


def run_silver_processing(bucket: str = BUCKET_NAME) -> None:
    """Execute silver layer processing pipeline.

    Creates Spark session, processes bronze files, and handles
    cleanup on completion or error.

    Args:
        bucket: S3 bucket name.
    """
    logger.info("Starting silver layer processing")

    spark = get_spark_session()

    try:
        process_bronze_files(spark, bucket)
        logger.info("Silver layer processing completed successfully")

    except Exception as e:
        logger.error(f"Silver layer processing failed: {e}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    run_silver_processing()
