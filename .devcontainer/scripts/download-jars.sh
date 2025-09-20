#!/bin/bash

set -euo pipefail

# Function to download JAR with verification
download_jar() {
    local jar_name="$1"
    local url="$2"
    local target_dir="$3"

    echo "Downloading $jar_name..."

    # Use HTTPS and curl with failure handling
    if ! curl -fL -o "${target_dir}/${jar_name}" "$url"; then
        echo "Failed to download $jar_name from $url" >&2
        exit 1
    fi

    # Verify file exists and is not empty
    if [ ! -s "${target_dir}/${jar_name}" ]; then
        echo "Downloaded file ${target_dir}/${jar_name} is empty" >&2
        exit 1
    fi

    echo "Successfully downloaded $jar_name"
}

# Create jars directory if it doesn't exist
mkdir -p jars

# Download JARs with pinned versions and HTTPS URLs
download_jar "hadoop-aws-3.3.4.jar" "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar" "jars"
download_jar "aws-java-sdk-bundle-1.12.262.jar" "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar" "jars"
download_jar "iceberg-spark-runtime-3.5_2.12-1.5.2.jar" "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.5.2/iceberg-spark-runtime-3.5_2.12-1.5.2.jar" "jars"
download_jar "delta-spark_2.12-3.2.0.jar" "https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar" "jars"

echo "All JARs downloaded successfully"
