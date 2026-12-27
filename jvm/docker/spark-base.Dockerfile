# Spark plus the lakehouse jars every Railyard Spark job needs. Job images build on top of this.
# Version rule: iceberg-spark-runtime must exist for the Spark minor version (ADR-0003).
FROM spark:4.1.4-scala2.13-java21-ubuntu@sha256:fde6b00cf6f48b90229e036a4653a5503b97b893d5ae7de77bb8a4a1287e4d45

ARG ICEBERG_VERSION=1.12.0
ARG POSTGRES_JDBC_VERSION=42.7.15

# With their checksums: these jars see every password of a job. A new version needs new ones (sha256sum).
USER root
ADD --chmod=644 --checksum=sha256:3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881 \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar /opt/spark/jars/

ENV PATH=/opt/spark/bin:$PATH TZ=UTC
# The `spark` user of the base image
USER 185
WORKDIR /tmp
