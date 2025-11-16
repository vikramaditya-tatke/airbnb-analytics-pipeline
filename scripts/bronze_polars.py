#!/usr/bin/env python3
"""
Polars-based data ingestion script for streaming CSV data from URLs to S3.

This script provides high-performance data ingestion using Polars' lazy evaluation
and streaming capabilities. It processes multiple CSV files concurrently from
various sources and writes them as compressed Parquet files to S3 storage.

Features:
- Streaming CSV processing with Polars for memory efficiency
- Concurrent processing using ProcessPoolExecutor
- Automatic S3 credential handling via environment variables or IAM roles
- Robust error handling with detailed logging
- Compressed Parquet output with ZSTD compression
"""

import json
import logging
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
from urllib.parse import urlparse

import polars as pl

# Use standard logging for consistency with the other script
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)


def stream_url_to_s3_with_polars(input_url: str, s3_uri: str) -> float:
    """
    Reads data from a URL in a streaming fashion using Polars and writes it to S3.
    This function assumes AWS credentials are configured in the environment
    (e.g., via AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, or an IAM role).

    Args:
        input_url: URL of the input file (e.g., CSV).
        s3_uri: S3 URI where the processed data will be written.

    Returns:
        float: The total time taken for the ingestion in seconds.
    """
    ingestion_start = time.perf_counter()
    try:
        logging.info(f"Streaming ingestion started for url: {input_url}")

        # Polars' scan_csv initiates a lazy frame that streams data
        lf = pl.scan_csv(input_url)

        # sink_parquet will execute the query and write to S3 in a streaming fashion.
        # It uses s3fs under the hood, which automatically finds AWS credentials
        # from environment variables or IAM roles.
        lf.sink_parquet(
            path=s3_uri,
            compression="zstd",
            compression_level=9,
        )

        ingestion_time = time.perf_counter() - ingestion_start
        return ingestion_time

    except Exception:
        ingestion_time = time.perf_counter() - ingestion_start
        logging.error(
            f"Ingestion failed for url: {input_url}, \nTime: {ingestion_time:.2f} seconds",
            exc_info=True,
        )
        # Re-raise the exception to be caught by the main process
        raise


def get_s3_uri(url: str, bucket_name: str) -> str:
    """
    Generate S3 URI from the input URL using robust parsing.

    Args:
        url: Input URL to parse.
        bucket_name: The S3 bucket to write to.

    Returns:
        str: Generated S3 URI.
    """
    try:
        path = Path(urlparse(url).path)
        # Example path.parts: ('/', 'data', 'insideairbnb.com', ..., 'london', '2023-09-03', 'data', 'listings.csv.gz')
        file_name = path.name.replace(".csv.gz", ".parquet.zstd")
        city = path.parts[-4]
        date = path.parts[-3]
        s3_uri = f"s3://{bucket_name}/bronze/polars/{date}_{city}_{file_name}"
        return s3_uri
    except IndexError:
        logging.error(f"Could not parse expected parts from URL path: {url}")
        raise ValueError(f"Malformed URL path structure for: {url}")


def main():
    """
    Main execution function for Polars-based data ingestion.

    Orchestrates the entire ingestion process by:
    1. Loading configuration from cities.json
    2. Setting up parallel processing with ProcessPoolExecutor
    3. Submitting ingestion tasks for each URL
    4. Monitoring progress and handling errors
    5. Reporting final execution statistics
    """
    start_time = time.perf_counter()
    logging.info("Starting Polars ingestion script")

    try:
        # Load URLs from configuration
        config_path = Path("config/cities.json")
        logging.info("Loading URLs from configuration")
        with open(config_path, "r") as f:
            config_data = json.load(f)
            urls = config_data["airbnb_urls"]

        logging.info(f"Found {len(urls)} URLs to process")

        bucket_name = "airbnb-analytics-bucket-v2"

        # Process all URLs with multi-processing (4 workers)
        with ProcessPoolExecutor(max_workers=4) as executor:
            # Submit all tasks to the process pool
            future_to_url = {
                executor.submit(
                    stream_url_to_s3_with_polars,
                    url,
                    get_s3_uri(url, bucket_name=bucket_name),
                ): url
                for url in urls
            }

            # Wait for all tasks to complete and process results
            for future in as_completed(future_to_url):
                url = future_to_url[future]
                try:
                    ingestion_time = future.result()
                    logging.info(
                        f"Streaming completed for {url} in {ingestion_time:.2f} seconds"
                    )
                except Exception as e:
                    logging.error(f"Failed to process {url}: {str(e)}")

        execution_time = time.perf_counter() - start_time
        logging.info(
            f"Polars ingestion completed successfully in {execution_time:.2f} seconds"
        )

    except Exception as e:
        execution_time = time.perf_counter() - start_time
        logging.error(
            f"Failed to execute Polars ingestion script in {execution_time:.2f} seconds: {str(e)}"
        )


if __name__ == "__main__":
    main()
