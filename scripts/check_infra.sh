#!/bin/bash
# Verifies that the Phase 1 infrastructure is up and configured as expected.
# Exits non-zero on the first failed check. Run with: make check
set -uo pipefail

cd "$(dirname "$0")/.."
# shellcheck disable=SC1091
set -a; source .env; set +a

failures=0
check() {
    local description="$1"; shift
    if output=$("$@" 2>&1); then
        printf '  [ok]   %s\n' "$description"
    else
        printf '  [FAIL] %s\n%s\n' "$description" "$(echo "$output" | tail -5 | sed 's/^/         /')"
        failures=$((failures + 1))
    fi
}

echo "Container health"
for service in kafka minio postgres grafana producer spark; do
    check "$service is healthy" \
        bash -c "[ \"\$(docker inspect -f '{{.State.Health.Status}}' $service)\" = healthy ]"
done
for job in kafka-init minio-init; do
    check "$job finished with exit code 0" \
        bash -c "[ \"\$(docker inspect -f '{{.State.Status}}:{{.State.ExitCode}}' $job)\" = exited:0 ]"
done

echo "Kafka"
check "topic $KAFKA_TRADES_TOPIC has $KAFKA_TRADES_PARTITIONS partitions" \
    bash -c "docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
        --describe --topic $KAFKA_TRADES_TOPIC | grep -q 'PartitionCount: $KAFKA_TRADES_PARTITIONS'"
check "topic $KAFKA_DLQ_TOPIC exists" \
    docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
        --describe --topic "$KAFKA_DLQ_TOPIC"
check "broker runs in KRaft mode (metadata quorum answers)" \
    docker exec kafka /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 \
        describe --status

echo "MinIO"
check "bucket $MINIO_BUCKET exists" \
    docker exec -e "MC_HOST_lake=http://$MINIO_ROOT_USER:$MINIO_ROOT_PASSWORD@localhost:9000" \
        minio mc ls "lake/$MINIO_BUCKET"

# The probe object is overwritten on every run, so nothing needs deleting.
check "Spark access key can write to $MINIO_BUCKET but cannot create buckets" \
    bash -c "docker exec -e MC_HOST_spark=http://$MINIO_SPARK_ACCESS_KEY:$MINIO_SPARK_SECRET_KEY@localhost:9000 \
        minio sh -c 'echo ok | mc pipe spark/$MINIO_BUCKET/_healthcheck/probe >/dev/null \
                     && ! mc mb spark/bucket-spark-must-not-create 2>/dev/null'"

echo "PostgreSQL"
check "tables ohlcv_metrics, streaming_query_metrics, sink_commit_metrics exist" \
    bash -c "[ \"\$(docker exec postgres psql -U $POSTGRES_USER -d $POSTGRES_DB -tAc \
        \"select count(*) from information_schema.tables where table_schema='public' \
          and table_name in ('ohlcv_metrics','streaming_query_metrics','sink_commit_metrics')\")\" = 3 ]"
# Asks Postgres for the privileges directly: a failed test INSERT would not
# prove anything, since it could fail on a NOT NULL constraint instead.
check "grafana reader logs in with SELECT and without INSERT/UPDATE/DELETE" \
    bash -c "[ \"\$(docker exec -e PGPASSWORD=$GRAFANA_DB_PASSWORD postgres psql -h localhost \
        -U $GRAFANA_DB_USER -d $POSTGRES_DB -tAc \
        \"select has_table_privilege('ohlcv_metrics','SELECT')::text || ',' || \
                has_table_privilege('ohlcv_metrics','INSERT,UPDATE,DELETE')::text\")\" = 'true,false' ]"

check "spark writer can upsert metrics but cannot DELETE or create tables" \
    bash -c "[ \"\$(docker exec -e PGPASSWORD=$SPARK_DB_PASSWORD postgres psql -h localhost \
        -U $SPARK_DB_USER -d $POSTGRES_DB -tAc \
        \"select bool_and(has_table_privilege(t,'SELECT,INSERT,UPDATE'))::text || ',' || \
                bool_or(has_table_privilege(t,'DELETE'))::text || ',' || \
                has_schema_privilege('public','CREATE')::text from unnest(array[ \
                'ohlcv_metrics','streaming_query_metrics','sink_commit_metrics']) as t\")\" = 'true,false,false' ]"

echo "Grafana"
check "datasource CryptoPostgres connects" \
    bash -c "curl -fsS -u $GRAFANA_ADMIN_USER:$GRAFANA_ADMIN_PASSWORD \
        http://localhost:${GRAFANA_PORT:-3001}/api/datasources/uid/crypto-postgres/health | grep -q '\"status\":\"OK\"'"

if [ "$failures" -gt 0 ]; then
    echo "$failures check(s) failed"
    exit 1
fi
echo "All checks passed"
