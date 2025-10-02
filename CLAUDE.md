# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is an **Airbnb data analytics pipeline** that implements a bronze-silver-gold architecture for processing Inside Airbnb data at scale. The project has evolved from an F1 analytics system to focus on modern data engineering practices with PySpark, DuckDB, ClickHouse, and Airflow.

**Architecture:** `Inside Airbnb APIs → DuckDB (Bronze/S3) → PySpark (Silver/S3) → ClickHouse (Gold/Local) → Analytics`

## Development Environment

This project uses a containerized development environment with multiple services:

### Essential Commands

**Start all services:**
```bash
docker-compose up -d
```

**Check service status:**
```bash
docker-compose ps
```

**Install/update dependencies:**
```bash
uv sync  # Fast dependency management
```

**Stop all services:**
```bash
docker-compose down
```

### Service URLs
- **Spark Master UI:** http://localhost:8083
- **ClickHouse:** http://localhost:8123
- **Spark Workers:** http://localhost:8081, http://localhost:8082

## Pipeline Architecture

The data pipeline implements three distinct layers:

### Bronze Layer (Data Ingestion)
- **Technology:** DuckDB with HTTPFS extension
- **Purpose:** Stream CSV.gz files from Inside Airbnb URLs directly to Parquet
- **Storage:** S3 with partitioning by city/snapshot_date
- **Key Script:** `scripts/bronze_duckdb.py`

### Silver Layer (Data Processing)
- **Technology:** PySpark with distributed processing
- **Purpose:** Data cleaning, sentiment analysis (TextBlob), feature engineering
- **Storage:** S3 with partitioning by city/year/month
- **Key Script:** `scripts/silver_pyspark.py`

### Gold Layer (Analytics)
- **Technology:** ClickHouse for high-performance analytics
- **Purpose:** Materialized views, KPI tables, real-time analytics
- **Key Scripts:** ClickHouse table creation and ingestion scripts

## Key Development Commands

**Run bronze layer ingestion:**
```bash
python scripts/bronze_duckdb.py
```

**Run silver layer processing:**
```bash
python scripts/silver_pyspark.py
```

**Run performance benchmarks:**
```bash
python scripts/benchmarks.py
```

**Test specific DAG:**
```bash
pytest tests/dags/test_dag_example.py -v
```

**Run all tests:**
```bash
pytest tests/
```

**Code quality checks:**
```bash
ruff check .
ruff format .
```

## Configuration Management

### Critical Configuration Files

**`config/cities.json`:** Contains supported cities and their Inside Airbnb URLs for the data pipeline. Cities include London, Paris, NYC, SF, Amsterdam, Berlin, Barcelona, Rome, Tokyo, Sydney.

**`pyproject.toml`:** Python 3.12+ environment with key dependencies:
- `pyspark==4.0.1` (distributed processing)
- `duckdb==1.3.2` (bronze layer ingestion)
- `polars>=1.31.0` (alternative ingestion method)
- `boto3>=1.38.46` (AWS S3 access)

**`docker-compose.yml`:** Multi-service orchestration including:
- devcontainer (primary development environment)
- clickhouse (analytics database)
- spark-master + 2 workers (distributed processing)

**`.devcontainer/devcontainer.json`:** Full VS Code development setup with automated tooling installation.

### AWS Configuration
The pipeline requires AWS credentials for S3 access. Credentials are mounted read-only in containers via AWS SSO integration.

## Data Pipeline Scripts

### Core Processing Scripts

**`scripts/bronze_duckdb.py`:** DuckDB-based data ingestion using HTTPFS extension to stream CSV.gz files directly to S3 as Parquet with ZSTD compression.

**`scripts/silver_pyspark.py`:** PySpark processing for data cleaning, deduplication, sentiment analysis, and feature engineering. Handles distributed processing across the Spark cluster.

**`scripts/bronze_polars.py`:** Alternative Polars-based ingestion method for comparison and benchmarking.

**`scripts/benchmarks.py`:** Performance comparison between different processing engines (DuckDB vs Polars vs PySpark).

### Airflow Integration

**`dags/exampledag.py`:** Astronaut ETL example DAG using TaskFlow API with dynamic task mapping capabilities.

**`plugins/dag_summary_plugin.py`:** Custom FastAPI-based plugin for DAG summaries integrated as external Airflow views.

## Important Development Practices

### Git LFS for Large Files
All JAR files in `jars/` directory are tracked via Git LFS due to their size (AWS SDK: 267MB, Delta: 5.9MB, Iceberg: 40MB, Hadoop-AWS: 944KB). Always ensure Git LFS is installed when cloning:

```bash
git lfs install
```

### Container Architecture
The Spark cluster consists of:
- **Spark Master:** Accepts jobs on port 7077, web UI on 8080
- **2 Workers:** Each with 4GB RAM, 8 cores
- **AWS Integration:** Automatic credential mounting for S3 access
- **Networking:** All services communicate via `spark-network` bridge

### Data Processing Patterns
- **Compression:** ZSTD used throughout for optimal storage efficiency
- **Partitioning:** Strategic partitioning by city/date for query performance
- **Streaming:** Bronze layer uses HTTPFS to avoid local file downloads
- **Distributed:** Silver layer leverages Spark cluster for large-scale transformations

## Code Quality Standards

- **Linting/Formatting:** Ruff with 88-character line length
- **Pre-commit Hooks:** Automated code quality checks (bypass with `--no-verify` if needed)
- **Testing:** pytest-based test suite in `tests/` directory
- **Logging:** Structured logging with appropriate verbosity levels