# Spark plus the lakehouse jars every Railyard Spark job needs. Job images build on top of this.
# Version rule: iceberg-spark-runtime must exist for the Spark minor version (ADR-0003).
FROM spark:4.1.4-scala2.13-java21-ubuntu@sha256:fde6b00cf6f48b90229e036a4653a5503b97b893d5ae7de77bb8a4a1287e4d45

ARG ICEBERG_VERSION=1.12.0
ARG POSTGRES_JDBC_VERSION=42.7.15

USER root
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar /opt/spark/jars/

ENV PATH=/opt/spark/bin:$PATH TZ=UTC
# The `spark` user of the base image
USER 185
WORKDIR /tmp
