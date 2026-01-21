# Airbnb Analytics Pipeline

Bronze-silver-gold data pipeline for Inside Airbnb data at scale using modern data engineering tools.

## Architecture

```
Inside Airbnb APIs → DuckDB/Polars (Bronze/S3) → PySpark (Silver/S3) → ClickHouse (Gold/Local)
```

## Tech Stack

- **Bronze Layer**: DuckDB with HTTPFS or Polars for streaming CSV to Parquet
- **Silver Layer**: PySpark 4.0 with distributed processing on Spark cluster
- **Gold Layer**: ClickHouse for high-performance analytics
- **Storage**: AWS S3 with ZSTD compression
- **Orchestration**: Apache Airflow 3.1 with TaskFlow API

## Prerequisites

1. Docker and Docker Compose installed
2. Python 3.12+
3. AWS CLI configured with SSO: `aws configure sso`
4. Valid AWS SSO session: `aws sso login --profile your-profile`
5. Git LFS for JAR files
6. 16GB+ RAM recommended

## Quick Start

```bash
# Install dependencies
uv sync

# Start services
docker-compose up -d

# Bronze layer: Ingest raw data
python scripts/bronze_duckdb.py

# Silver layer: Clean and transform
python scripts/silver_pyspark.py
```

## Pipeline Layers

### Bronze Layer
Stream CSV.gz files from Inside Airbnb URLs to S3 Parquet with ZSTD compression.

**Scripts**:
- `scripts/bronze_duckdb.py` - DuckDB HTTPFS streaming
- `scripts/bronze_polars.py` - Polars lazy evaluation

### Silver Layer
Distributed PySpark processing for data cleaning, feature engineering, and sentiment analysis.

**Script**:
- `scripts/silver_pyspark.py` - Data transformations on Spark cluster

### Gold Layer
Analytics-optimized data in ClickHouse with materialized views (in progress).

## Configuration

- `config/cities.json` - Inside Airbnb URLs for supported cities
- `pyproject.toml` - Python dependencies
- `docker-compose.yml` - Container orchestration (Spark, ClickHouse, devcontainer)

## Docker Services

- **Spark Master**: http://localhost:8083
- **Spark Workers**: http://localhost:8081, 8082
- **ClickHouse**: http://localhost:8123

## Development

```bash
# Linting and formatting
ruff check .
ruff format .

# Run tests
pytest tests/
```

## Data Sources

Inside Airbnb data for 118+ cities including:
- Listings (property details, pricing, amenities)
- Calendar (daily availability and pricing)
- Reviews (guest feedback with timestamps)

From http://insideairbnb.com/get-the-data/
