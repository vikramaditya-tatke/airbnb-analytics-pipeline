#!/usr/bin/env python3
"""DuckDB bronze layer ingestion for Airbnb data pipeline.

Streams CSV.gz files from Inside Airbnb URLs to S3 as Parquet files
with ZSTD compression. Uses HTTPFS extension for direct URL access without
local downloads.
"""

import json
import logging
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
from urllib.parse import urlparse

import duckdb

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)


def setup_duckdb_connection():
    """Configure DuckDB connection for S3 operations.

    Installs HTTPFS extension for URL access and configures AWS S3
    credentials. AWS credentials should be available in the environment.

    Returns:
        duckdb.DuckDBPyConnection: Configured connection object.
    """
    try:
        logging.info("Setting up DuckDB Connection")
        config = {"memory_limit": "0.5GB", "temp_directory": "temp_duckdb"}
        conn = duckdb.connect(database=":memory:", config=config)
        conn.execute("INSTALL httpfs; LOAD httpfs; INSTALL aws; LOAD aws;")
        conn.execute("""
            CREATE OR REPLACE SECRET secret (
                TYPE s3,
                REGION 'eu-west-2',
                ENDPOINT 's3.eu-west-2.amazonaws.com'
            );
            """)
        return conn
    except Exception as e:
        logging.error("Failed to set up DuckDB connection", str(e))
        raise


def duckdb_ingest_to_s3(input_url: str, s3_uri: str) -> float:
    """Stream CSV from URL to S3 as Parquet with ZSTD compression.

    Args:
        input_url: Source CSV.gz file URL.
        s3_uri: Destination S3 URI for Parquet output.

    Returns:
        float: Ingestion time in seconds.

    Raises:
        Exception: If ingestion fails.
    """
    ingestion_start = time.perf_counter()
    conn = setup_duckdb_connection()
    try:
        logging.info(f"Streaming ingestion started for url: {input_url}")
        conn.execute(f"""
            COPY (
                SELECT *
                FROM read_csv_auto('{input_url}')
            ) TO '{s3_uri}' (FORMAT 'parquet', COMPRESSION 'ZSTD', COMPRESSION_LEVEL 9);
        """)

        ingestion_time = time.perf_counter() - ingestion_start

        return ingestion_time

    except Exception:
        ingestion_time = time.perf_counter() - ingestion_start
        logging.error(
            f"Ingestion failed for url: {input_url}, \nTime: {ingestion_time} seconds",
        )
        raise


def get_s3_uri(url: str, bucket_name: str) -> str:
    """Generate S3 output path from Inside Airbnb URL.

    Parses URL components to extract city, date, and filename, then
    constructs S3 URI in format:
    s3://{bucket}/bronze/duckdb/{date}_{city}_{filename}.parquet.zstd

    Args:
        url: Source Inside Airbnb URL.
        bucket_name: Target S3 bucket name.

    Returns:
        str: S3 URI for output Parquet file.
    """
    path = Path(urlparse(url).path)
    file_name = path.name.replace(".csv.gz", ".parquet.zstd")
    city = path.parts[-4]
    date = path.parts[-3]

    s3_uri = f"s3://{bucket_name}/bronze/duckdb/{date}_{city}_{file_name}"
    return s3_uri


def main():
    """Orchestrate bronze layer ingestion with parallel processing.

    Loads city URLs from config, processes them concurrently with 4 workers,
    and writes Parquet files to S3.
    """
    start_time = time.perf_counter()

    logging.info("Starting DuckDB ingestion script")

    try:
        config_path = Path("config/cities.json")
        logging.info("Loading URLs from configuration")

        with open(config_path, "r") as f:
            config_data = json.load(f)
            urls = config_data["airbnb_urls"]

        logging.info(f"Found {len(urls)} URLs to process")

        with ProcessPoolExecutor(max_workers=4) as executor:
            future_to_url = {
                executor.submit(
                    duckdb_ingest_to_s3,
                    url,
                    get_s3_uri(url, bucket_name="airbnb-analytics-bucket-v2"),
                ): url
                for url in urls
            }

            for future in as_completed(future_to_url):
                url = future_to_url[future]
                try:
                    ingestion_time = future.result()
                    logging.info(f"Streaming completed in {ingestion_time} seconds")
                except Exception as e:
                    logging.error(f"Failed to process {url}: {str(e)}")

        execution_time = time.perf_counter() - start_time
        logging.info(
            f"DuckDB ingestion completed successfully: {execution_time} seconds"
        )

    except Exception as e:
        execution_time = time.perf_counter() - start_time
        logging.error(f"Failed to execute DuckDB ingestion script {str(e)}")


if __name__ == "__main__":
    main()
