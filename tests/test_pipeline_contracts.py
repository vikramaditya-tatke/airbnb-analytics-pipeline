"""Local contract checks for the implemented bronze and silver pipeline.

These checks assert intended data behavior, so existing pipeline defects are
reported as failures. They never write to S3 or require production services.
Run with Python 3.12 and Java 17/21; see docs/PIPELINE_VERIFICATION.md.
"""

import csv
import gzip
import json
import subprocess
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path
from zipfile import is_zipfile

import duckdb
import pytest
from pyspark.sql import DataFrameWriter, SparkSession

from airbnb_pipeline.config import load_settings
from airbnb_pipeline.ingestion import convert_to_parquet
from airbnb_pipeline.models import Engine
from scripts import bronze_duckdb, silver_pyspark as silver

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]")
        .appName("airbnb-pipeline-contracts")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def listings(spark):
    rows = []
    for index, price in enumerate(["$10.00", "$20.00", "$30.00", "$40.00", "$50.00"]):
        rows.append(
            {
                "id": index + 1,
                "host_id": 10,
                "latitude": 51.5,
                "longitude": -0.1,
                "accommodates": 2,
                "bedrooms": 1,
                "beds": 1,
                "minimum_nights": 1,
                "maximum_nights": 30,
                "number_of_reviews": 5,
                "review_scores_rating": 4.9,
                "price": price,
                "host_since": "2020-01-01",
                "last_scraped": "2025-08-04",
                "first_review": "2020-02-01",
                "last_review": "2025-07-01",
                "room_type": "Entire home/apt",
                "name": "Test listing",
            }
        )
    return spark.createDataFrame(rows)


@pytest.fixture
def local_silver(tmp_path, monkeypatch):
    """Redirect only the output URI; use the real Spark writer and write mode."""
    parquet = DataFrameWriter.parquet

    def write_local(writer, path, *args, **kwargs):
        destination = tmp_path / Path(path).name
        return parquet(writer, str(destination), *args, **kwargs)

    monkeypatch.setattr(DataFrameWriter, "parquet", write_local)
    return tmp_path


def test_config_has_complete_snapshots_and_unique_paths(monkeypatch):
    monkeypatch.chdir(ROOT)
    urls = json.loads((ROOT / "config/cities.json").read_text())["airbnb_urls"]
    silver_paths = set(silver.get_bronze_files_from_config())
    snapshots = {}
    paths = []
    for url in urls:
        snapshot, filename = url.rsplit("/data/", 1)
        snapshots.setdefault(snapshot, set()).add(filename)
        path = bronze_duckdb.get_s3_uri(url, silver.BUCKET_NAME)
        assert path.replace("s3://", "s3a://", 1) in silver_paths
        paths.append(path)
    assert len(paths) == len(set(paths))
    assert all(
        files == {"listings.csv.gz", "calendar.csv.gz", "reviews.csv.gz"}
        for files in snapshots.values()
    )


@pytest.mark.parametrize("engine", ["duckdb", "polars"])
def test_bronze_gzip_to_zstd_parquet(tmp_path, engine):
    source = tmp_path / "listings.csv.gz"
    output = tmp_path / "listings.parquet.zstd"
    with gzip.open(source, "wt", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["id", "price", "name"])
        writer.writerow([1479180592963909643, "$1,234.50", "Test listing"])
    convert_to_parquet(source, output, Engine(engine), load_settings())
    with duckdb.connect() as connection:
        row = connection.read_parquet(str(output)).fetchone()
        codecs = connection.execute(
            "SELECT DISTINCT compression FROM parquet_metadata(?)", [str(output)]
        ).fetchall()
    # The new bronze contract preserves every field as a source string.
    assert row == ("1479180592963909643", "$1,234.50", "Test listing")
    assert codecs == [("ZSTD",)]


@pytest.mark.parametrize("script", ["bronze_duckdb.py", "bronze_polars.py"])
def test_bronze_cli_returns_failure_for_missing_configuration(tmp_path, script):
    result = subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts" / script),
            "--config",
            str(tmp_path / "missing.toml"),
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0, result.stderr


def test_price_normalization(spark):
    frame = spark.createDataFrame([("$1,234.50",)], "price string")
    assert silver.normalize_price_column(frame, "price").first().price_clean == (
        Decimal("1234.50")
    )


def test_price_normalization_handles_missing_values(spark):
    frame = spark.createDataFrame([("",), (None,)], "price string")
    assert [
        row.price_clean
        for row in silver.normalize_price_column(frame, "price").collect()
    ] == [None, None]


def test_listings_preserve_modern_ids(listings):
    from pyspark.sql.functions import lit

    frame = listings.limit(1).withColumn("id", lit(1479180592963909643))
    assert silver.clean_listings(frame, "albany").first().id == 1479180592963909643


def test_listings_preserve_fractional_ratings(listings):
    result = silver.clean_listings(listings, "albany").first()
    assert result.review_scores_rating == pytest.approx(4.9)


def test_listings_have_multiple_price_buckets(listings):
    rows = silver.clean_listings(listings, "albany").select("price_bucket_5").collect()
    assert len({row.price_bucket_5 for row in rows}) > 1


def test_listings_preserve_source_snapshot(listings):
    rows = silver.clean_listings(listings, "albany").select("snapshot_date").collect()
    assert {str(row.snapshot_date) for row in rows} == {"2025-08-04"}


@pytest.mark.parametrize("available", ["t", True])
def test_calendar_accepts_bronze_availability_types(spark, available):
    frame = spark.createDataFrame(
        [(1, "2025-08-05", available, "$10.00", "$10.00", 1, 30)],
        [
            "listing_id",
            "date",
            "available",
            "price",
            "adjusted_price",
            "minimum_nights",
            "maximum_nights",
        ],
    )
    result = silver.clean_calendar(frame, "albany").first()
    assert (result.available, result.occupied) == (1, 0)


def test_reviews_preserve_modern_ids(spark):
    frame = spark.createDataFrame(
        [(1479896777105020048, 1479180592963909643, 10, "2025-08-01", "Great stay")],
        ["id", "listing_id", "reviewer_id", "date", "comments"],
    )
    result = silver.clean_reviews(frame, "albany").first()
    assert result.id == 1479896777105020048
    assert result.listing_id == 1479180592963909643


def test_reviews_reject_whitespace_only_comments(spark):
    frame = spark.createDataFrame(
        [(1, 1, 10, "2025-08-01", "   ")],
        ["id", "listing_id", "reviewer_id", "date", "comments"],
    )
    assert silver.clean_reviews(frame, "albany").count() == 0


def test_reviews_sentiment_distinguishes_positive_and_negative(spark):
    frame = spark.createDataFrame(
        [
            (1, 1, 10, "2025-08-01", "Wonderful, perfect stay!"),
            (2, 1, 11, "2025-08-02", "Terrible, awful stay!"),
        ],
        ["id", "listing_id", "reviewer_id", "date", "comments"],
    )
    rows = silver.clean_reviews(frame, "albany").orderBy("id").collect()
    assert rows[0].polarity > 0 > rows[1].polarity


def test_silver_write_retains_both_cities(spark, local_silver):
    for city in ["albany", "london"]:
        frame = spark.createDataFrame(
            [(1, city, date(2025, 8, 4))], "id long, city string, snapshot_date date"
        )
        silver.write_to_silver(
            frame, "listings", ["city", "year", "month"], "verification-only"
        )
    rows = spark.read.parquet(str(local_silver / "listings")).select("city").collect()
    assert {row.city for row in rows} == {"albany", "london"}


def test_silver_propagates_failed_input_files(spark, monkeypatch, tmp_path):
    monkeypatch.setattr(
        silver,
        "get_bronze_files_from_config",
        lambda *_args: [str(tmp_path / "2025-08-04_albany_listings.parquet.zstd")],
    )
    with pytest.raises(Exception):
        silver.process_bronze_files(spark, "verification-only")


def test_s3_runtime_has_required_real_jars():
    required = [
        ROOT / "jars/hadoop-aws-3.4.0.jar",
        ROOT / "jars/aws-java-sdk-bundle-1.12.262.jar",
    ]
    assert all(is_zipfile(path) for path in required), (
        "Required JAR is missing or is a Git LFS pointer: "
        + ", ".join(
            str(path.relative_to(ROOT)) for path in required if not is_zipfile(path)
        )
    )
