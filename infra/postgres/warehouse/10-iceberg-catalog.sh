#!/bin/sh
# The Iceberg JDBC catalog gets its own database and role, isolated from the warehouse schemas.
psql -v ON_ERROR_STOP=1 -v password="$ICEBERG_CATALOG_PASSWORD" \
  --username "$POSTGRES_USER" --dbname postgres <<'SQL'
CREATE ROLE iceberg LOGIN PASSWORD :'password';
CREATE DATABASE iceberg_catalog OWNER iceberg;
SQL
