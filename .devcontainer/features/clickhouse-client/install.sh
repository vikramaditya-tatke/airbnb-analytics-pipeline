#!/bin/bash

set -eu

echo "Installing ClickHouse client..."

# Install necessary packages
apt-get update -y
apt-get install -y --no-install-recommends apt-transport-https ca-certificates curl gnupg
# Clean up apt lists to reduce image size
rm -rf /var/lib/apt/lists/*

# Download and add the ClickHouse GPG key
echo "Downloading and adding ClickHouse GPG key..."
curl -fsSL 'https://packages.clickhouse.com/rpm/lts/repodata/repomd.xml.key' | gpg --dearmor -o /usr/share/keyrings/clickhouse-keyring.gpg

# Add the ClickHouse repository
echo "Adding ClickHouse repository..."
ARCH=$(dpkg --print-architecture)
echo "deb [signed-by=/usr/share/keyrings/clickhouse-keyring.gpg arch=${ARCH}] https://packages.clickhouse.com/deb stable main" | tee /etc/apt/sources.list.d/clickhouse.list > /dev/null

# Update apt list and install clickhouse-client
echo "Updating apt list and installing clickhouse-client..."
apt-get update -y
apt-get install -y --no-install-recommends clickhouse-client
# Clean up apt lists again
rm -rf /var/lib/apt/lists/*

echo "ClickHouse client installation complete."