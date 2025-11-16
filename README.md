# Airbnb Data Analytics Pipeline

A comprehensive data engineering pipeline implementing medallion architecture (bronze-silver-gold) for processing Inside Airbnb data at scale using modern data stack technologies.

## Architecture Overview

```
Inside Airbnb APIs → DuckDB (Bronze/S3) → PySpark (Silver/S3) → ClickHouse (Gold/Local) → Analytics
```

### Data Layers

- **Bronze Layer**: Raw data ingestion from Inside Airbnb URLs using DuckDB with HTTPFS extension
- **Silver Layer**: Cleaned and transformed data with PySpark including sentiment analysis
- **Gold Layer**: Analytics-optimized data in ClickHouse with real-time materialized views
- **KPI Layer**: Pre-aggregated metrics for occupancy, revenue, sentiment, and neighborhood analytics

## Features

- **Multi-Engine Data Processing**: DuckDB, Polars, and PySpark for optimal performance
- **Distributed Processing**: Spark cluster with 2 workers (4GB RAM, 8 cores each)
- **Streaming Ingestion**: Direct CSV.gz to Parquet conversion without local storage
- **Cloud Storage**: AWS S3 integration with SSO authentication
- **High-Performance Analytics**: ClickHouse for sub-second query performance
- **Containerized Development**: Docker Compose orchestration of all services
- **Airflow Integration**: DAG orchestration with TaskFlow API and custom plugins

## Technology Stack

| Component | Technology | Purpose |
|-----------|------------|---------|
| Data Discovery | Python + HTTP + Polars | URL discovery and manifest generation |
| Data Ingestion | DuckDB + HTTPFS | Efficient CSV.gz to Parquet conversion |
| Data Processing | PySpark 4.0.1 | ETL transformations and sentiment analysis |
| Data Warehouse | ClickHouse | High-performance analytics database |
| Storage | AWS S3 | Scalable object storage for bronze/silver layers |
| Compression | ZSTD | Optimal compression for both Parquet and ClickHouse |
| Orchestration | Apache Airflow | Workflow scheduling and monitoring |
| Container Runtime | Docker Compose | Multi-service orchestration |

## Prerequisites

1. **Docker and Docker Compose** installed
2. **Python 3.12+** (for local development)
3. **AWS CLI** configured with SSO: `aws configure sso`
4. **Valid AWS SSO session**: `aws sso login --profile your-profile`
5. **Git LFS** installed for large file handling (JAR files)
6. **16GB+ RAM** recommended for PySpark processing

## Installation

1. **Clone the repository:**
   ```bash
   git clone <repository-url>
   cd f1-etl-and-analysis
   ```

2. **Install Git LFS:**
   ```bash
   # Ubuntu/Debian
   sudo apt-get install git-lfs

   # macOS
   brew install git-lfs

   # Initialize Git LFS
   git lfs install
   git lfs pull  # Download JAR files
   ```

3. **Install Python dependencies:**
   ```bash
   # Using uv (recommended)
   uv sync

   # Or using pip
   pip install -r requirements.txt
   ```

4. **Configure AWS credentials:**
   ```bash
   aws configure sso
   aws sso login --profile your-profile
   export AWS_PROFILE=your-profile
   ```

5. **Set up environment variables:**
   ```bash
   cp .env.example .env
   # Edit .env with your AWS and ClickHouse settings
   ```

## Quick Start

1. **Start all services:**
   ```bash
   docker-compose up -d
   ```

2. **Check service status:**
   ```bash
   docker-compose ps
   ```

3. **Access web interfaces:**
   - **Spark Master UI**: http://localhost:8083
   - **Spark Worker 1 UI**: http://localhost:8081
   - **Spark Worker 2 UI**: http://localhost:8082
   - **ClickHouse HTTP**: http://localhost:8123

4. **Run the data pipeline:**
   ```bash
   # Bronze layer: Ingest raw data from Inside Airbnb
   python scripts/bronze_duckdb.py

   # Silver layer: Clean and transform data
   python scripts/silver_pyspark.py

   # Gold layer: Load into ClickHouse (coming soon)
   ```

5. **Run benchmarks:**
   ```bash
   python scripts/benchmarks.py
   ```

## Data Sources

This pipeline processes three main datasets from **Inside Airbnb** for 118+ cities worldwide:

### Dataset Types

- **Listings**: Property details, host information, pricing, amenities
- **Calendar**: Daily availability and pricing data for the next 365 days
- **Reviews**: Guest reviews with timestamps and reviewer information

### Supported Cities (Examples)

- **Europe**: London, Paris, Amsterdam, Berlin, Barcelona, Rome, Vienna, Prague
- **North America**: New York City, San Francisco, Los Angeles, Chicago, Toronto
- **Asia-Pacific**: Tokyo, Sydney, Melbourne, Singapore, Bangkok
- **South America**: Buenos Aires, Rio de Janeiro, Santiago

**Total**: 365 CSV.gz files (3 datasets × 118+ cities) from http://insideairbnb.com/get-the-data/

## Pipeline Execution

### 1. Bronze Layer - Data Ingestion

**Purpose**: Stream raw CSV.gz files from Inside Airbnb to S3 as optimized Parquet files

**Technologies**: DuckDB with HTTPFS extension OR Polars

```bash
# DuckDB-based ingestion (recommended)
python scripts/bronze_duckdb.py

# Polars-based ingestion (alternative)
python scripts/bronze_polars.py
```

**What it does**:
- Discovers available snapshots from `config/cities.json`
- Streams CSV.gz files directly from URLs (no local downloads)
- Converts to Parquet with ZSTD compression level 9
- Writes to S3: `s3://bucket/bronze/duckdb/{date}_{city}_{filename}.parquet.zstd`
- Processes files concurrently with 4 workers

### 2. Silver Layer - Data Processing

**Purpose**: Clean, transform, and enrich data using distributed PySpark processing

**Technology**: PySpark 4.0.1 on Spark cluster

```bash
python scripts/silver_pyspark.py
```

**Transformations**:
- **Data Cleaning**: Remove duplicates, handle missing values
- **Price Normalization**: Remove currency symbols, convert to decimal
- **Sentiment Analysis**: TextBlob analysis on reviews (polarity/subjectivity)
- **Feature Engineering**: 
  - Price buckets (quantile-based)
  - Room type standardization
  - Comment length analysis
  - Temporal features (year/month from dates)
- **Deduplication**: Keep latest record per listing_id
- **Output**: Partitioned by `city/year/month` in S3

### 3. Gold Layer - Analytics

**Purpose**: Load data into ClickHouse for high-performance analytics

**Technology**: ClickHouse

```bash
# Create ClickHouse tables (coming soon)
python scripts/clickhouse_create_tables.py

# Ingest from silver layer (coming soon)
python scripts/clickhouse_ingest.py
```

**Features**:
- Materialized views for common KPIs
- Real-time aggregations
- Sub-second query performance
- Optimized for OLAP workloads

## Project Structure

```
f1-etl-and-analysis/
├── config/                      # Configuration files
│   └── cities.json             # Inside Airbnb URLs for 118+ cities
├── dags/                        # Airflow DAG definitions
│   ├── .airflowignore
│   └── exampledag.py           # Example astronaut ETL DAG
├── plugins/                     # Airflow custom plugins
│   └── dag_summary_plugin.py   # FastAPI-based DAG statistics viewer
├── scripts/                     # Data pipeline scripts
│   ├── bronze_duckdb.py        # DuckDB-based bronze ingestion
│   ├── bronze_polars.py        # Polars-based bronze ingestion
│   ├── silver_pyspark.py       # PySpark silver processing
│   ├── benchmarks.py           # Performance comparisons
│   ├── nvd_duckdb.py           # Experimental CVE data ingestion
│   └── DATA_PIPELINE.md        # Detailed pipeline documentation
├── tests/                       # Test suite
│   └── dags/
│       └── test_dag_example.py # DAG validation tests
├── notebooks/                   # Jupyter notebooks
│   └── spark.ipynb             # PySpark exploration notebook
├── jars/                        # Spark JAR dependencies (Git LFS)
│   ├── aws-java-sdk-bundle-1.12.262.jar
│   ├── hadoop-aws-3.3.4.jar
│   ├── delta-spark_2.12-3.2.0.jar
│   └── iceberg-spark-runtime-3.5_2.12-1.5.2.jar
├── data/                        # Local data files (gitignored)
├── work/                        # Spark work directory (gitignored)
├── .venv/                       # Python virtual environment
├── docker-compose.yml           # Container orchestration
├── Dockerfile                   # Astronomer Airflow runtime
├── pyproject.toml              # Python dependencies
├── requirements.txt            # Generated pip requirements
├── airflow_settings.yaml       # Airflow connections/pools/variables
├── CLAUDE.md                   # AI assistant guidance
└── WARP.md                     # Warp terminal configuration
```

## Docker Services

### devcontainer
- **Purpose**: Primary development environment
- **Container**: `airflow-clickhouse-devcontainer`
- **Workspace**: `/workspaces/PersonalProjects/f1-etl-and-analysis`

### clickhouse
- **Purpose**: Analytics database
- **HTTP Interface**: http://localhost:8123
- **Native TCP**: localhost:9000
- **Credentials**: `clickhouse/clickhouse`
- **Data Persistence**: `$HOME/clickhouse/ch_data`

### spark-master
- **Purpose**: Distributed processing coordinator
- **Web UI**: http://localhost:8083
- **Job Submission**: spark://localhost:7077
- **App UI**: http://localhost:4040

### spark-worker-1 & spark-worker-2
- **Purpose**: Processing workers
- **Worker 1 UI**: http://localhost:8081
- **Worker 2 UI**: http://localhost:8082
- **Resources**: 4GB RAM, 8 cores each
- **AWS Credentials**: Mounted at `/home/spark/.aws`

## Performance Benchmarking

The project includes comprehensive benchmarks comparing different data processing engines:

```bash
python scripts/benchmarks.py
```

**Comparison Scope**:
- **Pandas**: Traditional DataFrame operations
- **Polars**: High-performance lazy evaluation
- **PySpark**: Distributed processing on cluster

**Test Operations**:
- CSV reading and parsing
- GroupBy aggregations
- Sorting and filtering
- Memory profiling

## Airflow Integration

### Example DAG

The project includes a production-ready example DAG (`dags/exampledag.py`):

**Features**:
- **TaskFlow API**: Python functions decorated with `@task`
- **Dynamic Task Mapping**: Automatically scales with API response
- **Asset-based Scheduling**: Data-driven workflow triggers
- **XCom**: Inter-task data passing
- **Error Handling**: Automatic retries configured

**Example Use Case**: Fetches current astronauts in space from Open Notify API and prints details for each

### Custom Plugins

**DAG Summary Plugin** (`plugins/dag_summary_plugin.py`):
- FastAPI-based REST endpoints
- DAG run statistics and task summaries
- External view integration
- JWT authentication support

### Testing

```bash
# Run all DAG tests
pytest tests/dags/ -v

# Specific test
pytest tests/dags/test_dag_example.py -v
```

**Tests Include**:
- Import error validation
- DAG tag verification
- Retry configuration checks

## Development Workflow

### Code Quality

```bash
# Linting
ruff check .

# Formatting
ruff format .

# Run all tests
pytest tests/ -v
```

### Pre-commit Hooks

Automated code quality checks on every commit:
- Ruff linting
- Format validation
- Type checking

**Bypass if needed**: `git commit --no-verify`

## AWS Configuration

### SSO Authentication

The cluster automatically mounts your AWS configuration from `~/.aws/` as read-only:

1. **Configure AWS SSO:**
   ```bash
   aws configure sso
   ```

2. **Login and activate session:**
   ```bash
   aws sso login --profile your-profile
   export AWS_PROFILE=your-profile
   ```

3. **Verify credentials:**
   ```bash
   aws sts get-caller-identity --profile your-profile
   ```

### S3 Access Configuration

PySpark sessions are pre-configured with:
- **S3A File System**: Optimized S3 performance
- **ProfileCredentialsProvider**: Automatic SSO credential detection
- **Hadoop AWS Libraries**: Version 3.3.4 with AWS SDK bundle 1.12.262
- **Region**: Configurable (default: eu-west-2)

### Environment Variables

```bash
export AWS_PROFILE=your-profile
export AWS_DEFAULT_REGION=eu-west-2
export S3_BUCKET_NAME=airbnb-analytics-bucket-v2
```

## Configuration Files

### config/cities.json

Contains Inside Airbnb URLs for all supported cities:

```json
{
  "airbnb_urls": [
    "https://data.insideairbnb.com/united-kingdom/england/london/2025-06-10/data/listings.csv.gz",
    "https://data.insideairbnb.com/united-kingdom/england/london/2025-06-10/data/calendar.csv.gz",
    "https://data.insideairbnb.com/united-kingdom/england/london/2025-06-10/data/reviews.csv.gz",
    ...
  ]
}
```

**Referenced by**: `bronze_duckdb.py` and `bronze_polars.py`

### pyproject.toml

Python dependencies and project metadata:
- **Python Version**: >=3.12,<3.13
- **Package Manager**: uv
- **Key Dependencies**: pyspark==4.0.1, duckdb==1.3.2, polars>=1.34.0, boto3>=1.38.46

### docker-compose.yml

Multi-service orchestration:
- Service definitions (devcontainer, clickhouse, spark-master, workers)
- Network configuration (spark-network bridge)
- Volume mappings for data persistence
- AWS credential mounting strategy

## Troubleshooting

### AWS Credentials Issues

1. **Check SSO login status:**
   ```bash
   aws sts get-caller-identity --profile your-profile
   ```

2. **Refresh SSO session:**
   ```bash
   aws sso login --profile your-profile
   ```

3. **Verify AWS config mount:**
   ```bash
   docker-compose exec spark-master ls -la /home/spark/.aws/
   ```

4. **Test S3 access from container:**
   ```bash
   docker-compose exec spark-master python -c "import boto3; print(boto3.Session().client('s3').list_buckets())"
   ```

### Spark Cluster Issues

1. **Check logs:**
   ```bash
   docker-compose logs spark-master
   docker-compose logs spark-worker-1
   docker-compose logs spark-worker-2
   ```

2. **Verify worker connectivity:**
   ```bash
   docker-compose logs spark-worker-1 | grep -i "connected"
   ```

3. **Check resource allocation:**
   - Visit http://localhost:8083 for cluster overview
   - Verify worker memory/CPU usage

4. **Restart cluster:**
   ```bash
   docker-compose down
   docker-compose up -d
   ```

### Data Processing Issues

1. **DuckDB memory errors:**
   - Reduce concurrent workers in ProcessPoolExecutor
   - Adjust `memory_limit` in DuckDB connection config

2. **Polars streaming issues:**
   - Use `sink_parquet()` instead of `write_parquet()` for large datasets
   - Enable streaming with `scan_csv()` instead of `read_csv()`

3. **PySpark performance:**
   - Check partition count: Too few = underutilization, too many = overhead
   - Monitor Spark UI at http://localhost:4040 during job execution
   - Adjust `spark.sql.shuffle.partitions` if needed

### S3 Access Issues

1. **Check Hadoop AWS JAR availability:**
   ```bash
   docker-compose exec spark-master find /opt/bitnami/spark -name "*hadoop-aws*"
   ```

2. **Verify S3 bucket permissions:**
   ```bash
   aws s3 ls s3://airbnb-analytics-bucket-v2/ --profile your-profile
   ```

3. **Check region configuration:**
   - Ensure S3 bucket region matches `AWS_DEFAULT_REGION`
   - Update PySpark configuration if needed

### Python Environment Issues

1. **Import errors:**
   ```bash
   uv sync  # Reinstall dependencies
   source .venv/bin/activate  # Reactivate environment
   ```

2. **Version conflicts:**
   - Check `pyproject.toml` constraints
   - Review `uv.lock` for actual resolved versions
   - Clear cache: `uv cache clean`

### ClickHouse Issues

1. **Connection refused:**
   ```bash
   docker-compose logs clickhouse
   docker-compose restart clickhouse
   ```

2. **Data persistence:**
   - Check volume mount: `ls -la $HOME/clickhouse/ch_data/`
   - Verify permissions

3. **Query performance:**
   - Check table engines (should use MergeTree family)
   - Verify partitioning strategy
   - Review query execution plan

## Performance Optimization

### Memory Management

**Polars Streaming:**
```python
# Good - streams to disk
lf = pl.scan_csv(url)
lf.sink_parquet(output_path)

# Avoid - loads entire dataset into memory
df = pl.read_csv(url)
df.write_parquet(output_path)
```

**DuckDB Memory Limits:**
```python
conn = duckdb.connect()
conn.execute("SET memory_limit='4GB'")
conn.execute("SET temp_directory='temp_duckdb'")
```

**PySpark Partitioning:**
```python
# Optimal partitioning for writes
df.repartition("city", "year", "month").write.parquet(path)

# Coalesce for fewer output files
df.coalesce(4).write.parquet(path)
```

### Parallel Processing

**ProcessPoolExecutor Pattern:**
```python
from concurrent.futures import ProcessPoolExecutor, as_completed

with ProcessPoolExecutor(max_workers=4) as executor:
    futures = {executor.submit(process_fn, item): item for item in items}
    for future in as_completed(futures):
        result = future.result()
```

**Spark Parallelism:**
- Default: 2 workers × 8 cores = 16 parallel tasks
- Configure via `spark.executor.instances` and `spark.executor.cores`
- Adjust `spark.sql.shuffle.partitions` based on data size

### Compression Strategies

- **ZSTD Level 9**: Cold storage (bronze/silver layers) - Best compression ratio
- **Snappy**: Hot data requiring fast reads - Best read performance
- **Gzip**: Compatibility requirements only - Balanced but slower

### Query Optimization

**ClickHouse Best Practices:**
- Use MergeTree engine family for analytics tables
- Create materialized views for common aggregations
- Partition by date for time-series data
- Use primary keys strategically for query patterns

**DuckDB Optimization:**
- Leverage automatic parallelism
- Use `read_csv_auto()` for schema inference
- Enable HTTPFS extension for direct URL access
- Utilize columnar pushdown predicates

## Scaling

### Adding Spark Workers

To add more workers, modify `docker-compose.yml`:

```yaml
spark-worker-3:
  image: bitnami/spark:latest
  container_name: spark-worker-3
  hostname: spark-worker-3
  environment:
    - SPARK_MODE=worker
    - SPARK_MASTER_URL=spark://spark-master:7077
    - SPARK_WORKER_MEMORY=4g
    - SPARK_WORKER_CORES=8
    - SPARK_WORKER_WEBUI_PORT=8083
  ports:
    - "8084:8083"
  volumes:
    - ${HOME}/.aws:/home/spark/.aws:ro
    - ./scripts:/opt/bitnami/spark/scripts
    - ./data:/opt/bitnami/spark/data
  depends_on:
    - spark-master
  networks:
    - spark-network
```

Then restart: `docker-compose up -d`

### Horizontal Scaling Strategies

1. **Increase Worker Count**: Add more Spark workers for parallel processing
2. **Increase Worker Resources**: Adjust memory/cores per worker
3. **Partition Data**: Split data by city/date for parallel ingestion
4. **Batch Processing**: Process cities in smaller batches to manage resources

## Git LFS Management

This project uses Git LFS for managing large JAR files:

### Tracked Files
- `jars/aws-java-sdk-bundle-1.12.262.jar` (267MB)
- `jars/delta-spark_2.12-3.2.0.jar` (5.9MB)
- `jars/iceberg-spark-runtime-3.5_2.12-1.5.2.jar` (40MB)
- `jars/hadoop-aws-3.3.4.jar` (944KB)

### Commands

```bash
# Track new JAR files
git lfs track "*.jar"

# Check tracked patterns
git lfs track

# List tracked files
git lfs ls-files

# Pull LFS objects
git lfs pull

# Push LFS objects
git lfs push origin main
```

## Additional Resources

### Documentation
- **PySpark 4.0**: https://spark.apache.org/docs/4.0.0/
- **DuckDB HTTPFS**: https://duckdb.org/docs/extensions/httpfs.html
- **Polars Guide**: https://docs.pola.rs/
- **ClickHouse**: https://clickhouse.com/docs/
- **Airflow Astronomer**: https://www.astronomer.io/docs/
- **Inside Airbnb**: http://insideairbnb.com/get-the-data/

### Project Documentation
- **Pipeline Details**: `scripts/DATA_PIPELINE.md`
- **AI Assistant Guide**: `CLAUDE.md`
- **Warp Terminal Config**: `WARP.md`

## Contributing

1. Fork the repository
2. Create a feature branch: `git checkout -b feature/amazing-feature`
3. Commit your changes: `git commit -m 'Add amazing feature'`
4. Push to the branch: `git push origin feature/amazing-feature`
5. Open a Pull Request

**Code Quality Requirements:**
- All tests must pass: `pytest tests/`
- Code must be formatted: `ruff format .`
- Linting must pass: `ruff check .`
- Pre-commit hooks must succeed

## License

This project is licensed under the MIT License - see the LICENSE file for details.

## Acknowledgments

- **Inside Airbnb**: For providing comprehensive, open-source Airbnb data
- **Bitnami**: For excellent Spark Docker images
- **Astronomer**: For Airflow runtime and orchestration tools
- **DuckDB Team**: For the amazing HTTPFS extension
- **Polars Team**: For high-performance DataFrame library

## Contact

For questions or feedback, please open an issue on GitHub.
