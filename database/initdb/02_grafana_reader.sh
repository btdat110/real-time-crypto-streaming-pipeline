#!/bin/sh
# Creates the read-only role Grafana connects with. This is a shell script, not
# SQL, so the password comes from the environment instead of the repository.
set -eu

: "${GRAFANA_DB_USER:?GRAFANA_DB_USER is required}"
: "${GRAFANA_DB_PASSWORD:?GRAFANA_DB_PASSWORD is required}"

psql -v ON_ERROR_STOP=1 \
    --username "$POSTGRES_USER" \
    --dbname "$POSTGRES_DB" \
    -v reader="$GRAFANA_DB_USER" \
    -v reader_password="$GRAFANA_DB_PASSWORD" \
    -v db="$POSTGRES_DB" <<'SQL'
CREATE ROLE :"reader" LOGIN PASSWORD :'reader_password';
GRANT CONNECT ON DATABASE :"db" TO :"reader";
GRANT USAGE ON SCHEMA public TO :"reader";
GRANT SELECT ON ALL TABLES IN SCHEMA public TO :"reader";
-- Tables created later by the pipeline owner are readable too.
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO :"reader";
SQL
