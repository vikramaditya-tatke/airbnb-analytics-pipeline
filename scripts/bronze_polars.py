#!/usr/bin/env python3
"""Polars bronze layer ingestion for Airbnb data pipeline.

Streams CSV.gz files from Inside Airbnb URLs to S3 as Parquet files
with ZSTD compression. Uses Polars lazy evaluation and streaming for
memory-efficient processing.
"""

import json
import logging
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
from urllib.parse import urlparse

import polars as pl

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)


def stream_url_to_s3_with_polars(input_url: str, s3_uri: str) -> float:
    """Stream CSV from URL to S3 as Parquet with ZSTD compression.

    Uses Polars lazy evaluation for memory-efficient streaming. Relies on
    s3fs for S3 access with AWS credentials from environment.

    Args:
        input_url: Source CSV.gz file URL.
        s3_uri: Destination S3 URI for Parquet output.

    Returns:
        float: Ingestion time in seconds.

    Raises:
        Exception: If ingestion fails.
    """
    ingestion_start = time.perf_counter()
    try:
        logging.info(f"Streaming ingestion started for url: {input_url}")

        lf = pl.scan_csv(input_url)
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
        raise


def get_s3_uri(url: str, bucket_name: str) -> str:
    """Generate S3 output path from Inside Airbnb URL.

    Parses URL to extract city, date, and filename, constructing S3 URI:
    s3://{bucket}/bronze/polars/{date}_{city}_{filename}.parquet.zstd

    Args:
        url: Source Inside Airbnb URL.
        bucket_name: Target S3 bucket name.

    Returns:
        str: S3 URI for output Parquet file.

    Raises:
        ValueError: If URL path structure is malformed.
    """
    try:
        path = Path(urlparse(url).path)
        file_name = path.name.replace(".csv.gz", ".parquet.zstd")
        city = path.parts[-4]
        date = path.parts[-3]
        s3_uri = f"s3://{bucket_name}/bronze/polars/{date}_{city}_{file_name}"
        return s3_uri
    except IndexError:
        logging.error(f"Could not parse expected parts from URL path: {url}")
        raise ValueError(f"Malformed URL path structure for: {url}")


def main():
    """Orchestrate bronze layer ingestion with Polars and parallel processing.

    Loads city URLs, processes concurrently with 4 workers, and writes
    Parquet files to S3.
    """
    start_time = time.perf_counter()
    logging.info("Starting Polars ingestion script")

    try:
        config_path = Path("config/cities.json")
        logging.info("Loading URLs from configuration")
        with open(config_path, "r") as f:
            config_data = json.load(f)
            urls = config_data["airbnb_urls"]

        logging.info(f"Found {len(urls)} URLs to process")

        bucket_name = "airbnb-analytics-bucket-v2"

        with ProcessPoolExecutor(max_workers=4) as executor:
            future_to_url = {
                executor.submit(
                    stream_url_to_s3_with_polars,
                    url,
                    get_s3_uri(url, bucket_name=bucket_name),
                ): url
                for url in urls
            }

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
