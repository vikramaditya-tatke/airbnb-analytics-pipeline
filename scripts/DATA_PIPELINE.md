# Airbnb Data Analytics Pipeline

A comprehensive data pipeline for processing and analyzing Airbnb listings data using modern data stack technologies. This project implements an end-to-end analytics pipeline that transforms raw Inside Airbnb data into actionable business insights through bronze-silver-gold data layers.

## 🏗️ Architecture Overview

```
Inside Airbnb APIs → DuckDB (Bronze/S3) → PySpark (Silver/S3) → ClickHouse (Gold/Local) → Analytics
                                                                          ↓
                                                                  Materialized Views
                                                                    (KPI Tables)
```

### Data Layers

- **Bronze Layer**: Raw data ingestion from Inside Airbnb URLs using DuckDB with HTTPFS extension
- **Silver Layer**: Cleaned and transformed data with PySpark including sentiment analysis
- **Gold Layer**: Analytics-optimized data in ClickHouse with real-time materialized views
- **KPI Layer**: Pre-aggregated metrics for occupancy, revenue, sentiment, and neighborhood analytics

## 🛠️ Technology Stack

| Component | Technology | Purpose |
|-----------|------------|----------|
| Data Discovery | Python + HTTP + Polars | URL discovery and manifest generation |
| Data Ingestion | DuckDB + HTTPFS | Efficient CSV.gz to Parquet conversion |
| Data Processing | PySpark + TextBlob | ETL transformations and sentiment analysis |
| Data Warehouse | ClickHouse | High-performance analytics database |
| Storage | AWS S3 | Scalable object storage for bronze/silver layers |
| Compression | ZSTD | Optimal compression for both Parquet and ClickHouse |
| Orchestration | Python CLI scripts | Simple, maintainable pipeline execution |

## 📊 Data Sources

This pipeline processes three main datasets from Inside Airbnb for 10+ major cities:

- **Listings**: Property details, host information, pricing, amenities
- **Calendar**: Daily availability and pricing data for the next 365 days
- **Reviews**: Guest reviews with timestamps and reviewer information

### Supported Cities

- London, Paris, New York City, San Francisco
- Amsterdam, Berlin, Barcelona, Rome
- Tokyo, Sydney

## 🚀 Quick Start

### Prerequisites

- Python 3.12+
- AWS credentials configured (for S3 access)
- ClickHouse server running locally (localhost:8123)
- 16GB+ RAM recommended for PySpark processing

### Installation

```bash
git clone <repository-url>
cd airbnb-data-pipeline

# Install dependencies
uv sync
# OR
pip install -e .
```

### Environment Setup

```bash
# Set AWS credentials
export AWS_ACCESS_KEY_ID="your_access_key"
export AWS_SECRET_ACCESS_KEY="your_secret_key"
export AWS_DEFAULT_REGION="us-west-2"

# Optional: Use ClickHouse MCP server instead of direct connection
export CH_USE_MCP="false"
```

## 📋 Pipeline Execution

### 1. Bronze Layer - Data Ingestion

```bash
# Discover and ingest raw data from Inside Airbnb
python scripts/run_bronze.py --cities config/cities.csv --since 5y --workers 8
```

This step:
- Discovers available snapshots for the last 5 years
- Downloads CSV.gz files directly from Inside Airbnb
- Converts to optimized Parquet format with ZSTD compression
- Stores in S3 with partitioning: `s3://airbnb-analytics-bucket/bronze/{city}/snapshot_date={YYYY-MM-DD}/{category}.parquet`

### 2. Silver Layer - Data Processing

```bash
# Clean and transform data with PySpark
python scripts/silver.py --cities config/cities.csv --city-filter london paris
```

This step:
- Deduplicates listings and normalizes price fields
- Performs sentiment analysis on reviews using TextBlob
- Creates feature engineering (price buckets, room type standardization)
- Partitions by city/year/month for optimal ClickHouse ingestion

### 3. Gold Layer - ClickHouse Setup

```bash
# Create ClickHouse tables
python scripts/clickhouse_create_tables.py

# Ingest processed data
python scripts/clickhouse_ingest.py --tables listings calendar reviews

# Create materialized views for KPIs
python scripts/create_materialized_views.py
```

### 4. Validation

```bash
# Validate data quality and pipeline health
python scripts/validate.py
```

## Quick Start

### Prerequisites

- Python 3.12+
- AWS account with S3 access
- ClickHouse server
- Metabase instance (optional)

### Installation

1. Clone the repository:
```bash
git clone <repository-url>
cd airbnb-data-pipeline
```

2. Install dependencies:
```bash
pip install -e .
```

3. Set up environment variables:
```bash
cp .env.example .env
# Edit .env with your credentials
```

### Configuration

Edit `config/config.yaml` to customize:
- AWS S3 bucket settings
- ClickHouse connection details
- PySpark configuration
- Data processing parameters

## Pipeline Execution

### 1. Bronze Layer Ingestion
Download and store raw data in Parquet format:
```bash
python scripts/bronze_polars.py
```

### 2. Silver Layer Processing
Clean and transform data with PySpark:
```bash
python scripts/silver.py
```

### 3. ClickHouse Setup
Create tables and materialized views:
```bash
# Create tables
clickhouse-client < scripts/create_clickhouse_tables.sql

# Create materialized views
clickhouse-client < scripts/create_materialized_views.sql
```

### 4. Gold Layer Ingestion
Load processed data into ClickHouse:
```bash
python scripts/ingest_clickhouse.py
```

## Data Flow

### Input Data
- **Listings**: Property details, host info, pricing, amenities
- **Calendar**: Availability and pricing over time
- **Reviews**: Guest reviews with timestamps

### Output KPIs
- Occupancy rates by neighborhood
- Average daily revenue
- Host performance metrics
- Review sentiment trends
- Neighborhood success metrics

## Metabase Dashboards

Three pre-designed dashboards for different audiences:

- **Executive**: High-level business metrics and trends
- **Marketing**: Market analysis and customer insights
- **Operations**: Host performance and operational efficiency

See `docs/metabase_dashboards.md` for detailed specifications.

## Development

### Project Structure
```
├── src/                    # Source code
│   └── data_fetch.py      # URL generation utilities
├── scripts/               # Executable scripts
│   ├── ingest_bronze.py
│   ├── preprocess_silver.py
│   ├── ingest_clickhouse.py
│   ├── create_clickhouse_tables.sql
│   └── create_materialized_views.sql
├── config/                # Configuration files
│   └── config.yaml
├── docs/                  # Documentation
└── tests/                 # Unit tests
```

## Monitoring & Maintenance

- **Data Quality**: Automated validation at each pipeline stage
- **Performance**: ClickHouse query optimization with proper indexing
- **Costs**: S3 storage monitoring and lifecycle policies
- **Alerts**: Error handling and notification systems