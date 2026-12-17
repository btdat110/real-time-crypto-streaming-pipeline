#!/bin/sh
# Creates the two application roles. This is a shell script, not SQL, so the
# passwords come from the environment instead of the repository.
#   - Spark writes with a role that can only read and upsert the metric tables.
#   - Grafana reads with a role that can only SELECT.
# Neither can create, alter or drop tables; only the owner (POSTGRES_USER) can.
set -eu

: "${SPARK_DB_USER:?SPARK_DB_USER is required}"
: "${SPARK_DB_PASSWORD:?SPARK_DB_PASSWORD is required}"
: "${GRAFANA_DB_USER:?GRAFANA_DB_USER is required}"
: "${GRAFANA_DB_PASSWORD:?GRAFANA_DB_PASSWORD is required}"

psql -v ON_ERROR_STOP=1 \
    --username "$POSTGRES_USER" \
    --dbname "$POSTGRES_DB" \
    -v writer="$SPARK_DB_USER" \
    -v writer_password="$SPARK_DB_PASSWORD" \
    -v reader="$GRAFANA_DB_USER" \
    -v reader_password="$GRAFANA_DB_PASSWORD" \
    -v db="$POSTGRES_DB" <<'SQL'
CREATE ROLE :"writer" LOGIN PASSWORD :'writer_password';
GRANT CONNECT ON DATABASE :"db" TO :"writer";
GRANT USAGE ON SCHEMA public TO :"writer";
-- UPSERT needs INSERT, UPDATE and SELECT (ON CONFLICT reads the existing row).
GRANT SELECT, INSERT, UPDATE ON ohlcv_metrics, streaming_query_metrics, sink_commit_metrics TO :"writer";

CREATE ROLE :"reader" LOGIN PASSWORD :'reader_password';
GRANT CONNECT ON DATABASE :"db" TO :"reader";
GRANT USAGE ON SCHEMA public TO :"reader";
GRANT SELECT ON ALL TABLES IN SCHEMA public TO :"reader";
-- Tables created later by the owner are readable too.
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO :"reader";
SQL
