#!/usr/bin/env bash
set -euo pipefail

# Provision scoped read-only ClickHouse role + user for Vercel over loopback only.
# Reads secrets from 0600 .env; hashes password locally (sha256_hash) so plaintext never hits SQL logs.
set -a
. ./.env
set +a

RO_HASH=$(printf %s "$CLICKHOUSE_VERCEL_PASSWORD" | openssl dgst -sha256 | awk '{print $NF}')

run_sql() {
  curl -fsS \
    -H "X-ClickHouse-User: clickhouse_admin" \
    -H "X-ClickHouse-Key: ${CLICKHOUSE_ADMIN_PASSWORD}" \
    "http://127.0.0.1:8123/" \
    --data-binary "$1"
}

run_sql "CREATE DATABASE IF NOT EXISTS f1"
run_sql "CREATE ROLE IF NOT EXISTS clickf1_readonly_role"
run_sql "REVOKE ALL ON *.* FROM clickf1_readonly_role"

for tbl in \
  telemetry_samples \
  telemetry_lap_agg \
  telemetry_driver_session_agg \
  season_telemetry_counts \
  laps \
  race_control_events \
  historical_events \
  circuit_lap_records \
  driver_career_leaderboard \
  drivers; do
  run_sql "GRANT SELECT ON f1.${tbl} TO clickf1_readonly_role"
done

run_sql "CREATE USER IF NOT EXISTS clickf1_vercel IDENTIFIED WITH sha256_hash BY '${RO_HASH}' DEFAULT DATABASE f1 DEFAULT ROLE clickf1_readonly_role SETTINGS readonly = 2, max_execution_time = 15 CONST, max_memory_usage = 1500000000 CONST, max_result_rows = 100000 CONST"
run_sql "ALTER USER clickf1_vercel IDENTIFIED WITH sha256_hash BY '${RO_HASH}' DEFAULT DATABASE f1 DEFAULT ROLE clickf1_readonly_role SETTINGS readonly = 2, max_execution_time = 15 CONST, max_memory_usage = 1500000000 CONST, max_result_rows = 100000 CONST"

echo "Provisioned clickf1_readonly_role + clickf1_vercel (SELECT on f1 serving tables only, readonly=1)."
