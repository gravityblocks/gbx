#!/usr/bin/env bash
set -euo pipefail

MIGRATIONS_DIR="provisioning/migrations"
CONTAINER_NAME="ci-relay-clickhouse-roundtrip-$$"
CH_IMAGE="clickhouse/clickhouse-server:26.8.2.7"
DB_NAME="relay_ci"
SYSTEM_DBS="'system','information_schema','INFORMATION_SCHEMA','default'"

cleanup() {
    docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

ch_query() {
    docker exec "$CONTAINER_NAME" clickhouse-client --query="$1"
}

ch_file() {
    docker exec -i "$CONTAINER_NAME" clickhouse-client --database="$DB_NAME" --multiquery < "$1"
}

schema_hash() {
    local dbs columns tables
    dbs=$(ch_query "SELECT name FROM system.databases WHERE name NOT IN ($SYSTEM_DBS) ORDER BY name")
    columns=$(ch_query "SELECT database, table, name, type, default_kind, default_expression FROM system.columns WHERE database NOT IN ($SYSTEM_DBS) ORDER BY database, table, name")
    tables=$(ch_query "SELECT database, name, engine, sorting_key, partition_key FROM system.tables WHERE database NOT IN ($SYSTEM_DBS) ORDER BY database, name")
    printf '%s\n%s\n%s' "$dbs" "$tables" "$columns" | sha256sum | awk '{print $1}'
}

docker run -d --name "$CONTAINER_NAME" "$CH_IMAGE" >/dev/null
for attempt in $(seq 1 30); do
    if ch_query "SELECT 1" >/dev/null 2>&1; then
        break
    fi
    if [ "$attempt" -eq 30 ]; then
        echo "ClickHouse did not become ready"
        exit 1
    fi
    sleep 1
done

ch_query "CREATE DATABASE $DB_NAME"
mapfile -t MIGRATIONS < <(find "$MIGRATIONS_DIR" -mindepth 1 -maxdepth 1 -type d | sort)
NUM=${#MIGRATIONS[@]}
if [ "$NUM" -eq 0 ]; then
    echo "no migrations found in $MIGRATIONS_DIR"
    exit 0
fi

declare -a SCHEMA_UP
SCHEMA_UP[0]=$(schema_hash)
for index in $(seq 0 $((NUM - 1))); do
    directory="${MIGRATIONS[$index]}"
    echo "up: $(basename "$directory")"
    ch_file "$directory/up.sql"
    SCHEMA_UP[$((index + 1))]=$(schema_hash)
done

FAIL=0
for index in $(seq $((NUM - 1)) -1 1); do
    directory="${MIGRATIONS[$index]}"
    echo "down: $(basename "$directory")"
    ch_file "$directory/down.sql"
    if [ "$(schema_hash)" != "${SCHEMA_UP[$index]}" ]; then
        echo "schema mismatch after rolling back $(basename "$directory")"
        FAIL=1
    fi
done

if [ "$FAIL" -ne 0 ]; then
    exit 1
fi
echo "migration roundtrip OK"
