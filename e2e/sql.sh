#!/usr/bin/env bash
# One SQL statement against the lake. The settings are those of LakeConfig; `just sql` provides the environment.
set -euo pipefail
c=spark.sql.catalog.lake
exec spark-sql --master "local[2]" -e "$1" \
  --conf spark.ui.enabled=false --conf spark.log.level=ERROR --conf spark.sql.session.timeZone=UTC \
  --conf spark.sql.catalogImplementation=in-memory --conf spark.sql.cli.print.header=true \
  --conf $c=org.apache.iceberg.spark.SparkCatalog --conf $c.type=jdbc \
  --conf $c.uri="$LAKE_CATALOG_URI" --conf $c.jdbc.user="$LAKE_CATALOG_USER" \
  --conf $c.jdbc.password="$LAKE_CATALOG_PASSWORD" --conf $c.jdbc.schema-version=V1 \
  --conf $c.warehouse="$LAKE_WAREHOUSE" --conf $c.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf $c.s3.endpoint="$LAKE_S3_ENDPOINT" --conf $c.s3.path-style-access=true
