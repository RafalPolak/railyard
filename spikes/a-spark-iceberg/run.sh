#!/usr/bin/env bash
# Spike A: Spark 4.1 + Iceberg 1.12 + SeaweedFS (S3FileIO) + JDBC catalog on Postgres, Java 21.
# Needs the stack running (`just up`).
set -euo pipefail
cd "$(dirname "$0")/../.."
docker build -q -t railyard/spark-base:dev -f jvm/docker/spark-base.Dockerfile jvm/docker >/dev/null
set -a; . ./.env; set +a
docker run --rm -i --network railyard_platform --memory 2g \
  -e AWS_ACCESS_KEY_ID="$S3_ACCESS_KEY" -e AWS_SECRET_ACCESS_KEY="$S3_SECRET_KEY" \
  -e AWS_REGION=us-east-1 -e CATALOG_PASSWORD="$ICEBERG_CATALOG_PASSWORD" \
  railyard/spark-base:dev bash -ec '
    cat > spike.sql
    java -version 2>&1 | head -1
    exec spark-sql --master "local[2]" -f spike.sql \
      --conf spark.ui.enabled=false \
      --conf spark.sql.session.timeZone=UTC \
      --conf spark.sql.shuffle.partitions=2 \
      --conf spark.sql.catalogImplementation=in-memory \
      --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
      --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
      --conf spark.sql.catalog.lake.type=jdbc \
      --conf spark.sql.catalog.lake.uri=jdbc:postgresql://warehouse-postgres:5432/iceberg_catalog \
      --conf spark.sql.catalog.lake.jdbc.user=iceberg \
      --conf spark.sql.catalog.lake.jdbc.password="$CATALOG_PASSWORD" \
      --conf spark.sql.catalog.lake.jdbc.schema-version=V1 \
      --conf spark.sql.catalog.lake.warehouse=s3://railyard-lake/warehouse \
      --conf spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
      --conf spark.sql.catalog.lake.s3.endpoint=http://seaweedfs:8333 \
      --conf spark.sql.catalog.lake.s3.path-style-access=true
  ' < spikes/a-spark-iceberg/spike.sql
