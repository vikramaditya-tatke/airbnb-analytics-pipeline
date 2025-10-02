# PySpark 4.0 Cluster with AWS SSO and S3 Support

This Docker Compose setup creates a PySpark 4.0 cluster using Bitnami images with support for AWS SSO and S3 data access.

## Features

- **Spark Master**: Web UI on port 8080, accepts jobs on port 7077
- **2 Spark Workers**: Each with 2GB memory and 2 cores
- **AWS SSO Integration**: Mounts your `~/.aws/config` for SSO authentication
- **S3 Access**: Pre-configured with necessary Hadoop AWS libraries

## Prerequisites

1. Docker and Docker Compose installed
2. AWS CLI configured with SSO: `aws configure sso`
3. Valid AWS SSO session: `aws sso login --profile your-profile`
4. Git LFS installed for large file handling

## Git LFS Setup

- **Install Git LFS:**
  ```bash
  # Ubuntu/Debian
  sudo apt-get install git-lfs

  # macOS
  brew install git-lfs

  # Or download from: https://git-lfs.com/
  ```

- **Initialize Git LFS:**
  ```bash
  git lfs install
  ```

- **Track JAR files:**
  ```bash
  git lfs track "*.jar"
  git add .gitattributes
  git commit -m "feat: add LFS tracking for JAR files"
  ```

## Quick Start

1. **Start the cluster:**
   ```bash
   docker-compose up -d
   ```

2. **Check cluster status:**
   ```bash
   docker-compose ps
   ```

3. **Access web interfaces:**
   - Spark Master UI: http://localhost:8080
   - Spark Worker 1 UI: http://localhost:8081
   - Spark Worker 2 UI: http://localhost:8082
   - Jupyter Notebook: http://localhost:8888

4. **Run the S3 example:**
   ```bash
   docker-compose exec spark-master python /opt/bitnami/spark/notebooks/s3_example.py
   ```

## Directory Structure

```
spark-etl/
├── docker-compose.yml
├── README.md
├── work/              # Spark work directory
├── data/              # Local data files
├── jars/              # Additional JAR files
└── notebooks/         # Jupyter notebooks and Python scripts
    └── s3_example.py  # Sample S3 integration script
```

## AWS SSO Configuration

The cluster automatically mounts your AWS configuration from `~/.aws/` as read-only. Make sure you have:

1. **AWS SSO configured:**
   ```bash
   aws configure sso
   ```

2. **Active SSO session:**
   ```bash
   aws sso login --profile your-profile
   ```

3. **Set default profile** (optional):
   ```bash
   export AWS_PROFILE=your-profile
   ```

## S3 Access Configuration

The Spark session is pre-configured with:

- **S3A File System**: For optimal S3 performance
- **Default AWS Credentials Provider**: Uses your SSO credentials
- **Hadoop AWS libraries**: Version 3.3.4 with AWS SDK bundle 1.12.262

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

### Spark Issues

1. **Check logs:**
   ```bash
   docker-compose logs spark-master
   docker-compose logs spark-worker-1
   ```

2. **Restart cluster:**
   ```bash
   docker-compose down
   docker-compose up -d
   ```

### S3 Access Issues

1. **Test S3 access from container:**
   ```bash
   docker-compose exec spark-master python -c "import boto3; print(boto3.Session().client('s3').list_buckets())"
   ```

2. **Check Hadoop AWS JAR availability:**
   ```bash
   docker-compose exec spark-master find /opt/bitnami/spark -name "*hadoop-aws*"
   ```

## Scaling Workers

To add more workers, copy the `spark-worker-2` service definition in `docker-compose.yml` and modify:

- Service name: `spark-worker-3`
- Container name: `spark-worker-3`
- Host port: `8083:8081`

Then restart: `docker-compose up -d --scale spark-worker-1=1 --scale spark-worker-2=1 --scale spark-worker-3=1`

## Custom JAR Files

Place additional JAR files in the `./jars/` directory. They will be available at `/opt/bitnami/spark/ivy/` inside containers.
   ```bash
   cd jars
   wget https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.5/hadoop-aws-3.3.5.jar
   wget https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.696/aws-java-sdk-bundle-1.12.696.jar
   ```
## Cleanup

```bash
docker-compose down -v
```

This removes all containers and volumes created by the compose file.
