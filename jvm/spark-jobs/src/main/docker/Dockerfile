# Build context: jvm/spark-jobs/build/install/spark-jobs, made by `gradle :spark-jobs:installDist`.
# Build the base image first: docker/spark-base.Dockerfile
ARG BASE=railyard/spark-base:dev
FROM ${BASE}

COPY *.jar lib/*.jar /opt/railyard/lib/
COPY log4j2.properties /opt/railyard/

# The class path is given to the driver directly: in local mode there is nobody to ship jars to.
ENTRYPOINT ["spark-submit", "--master", "local[*]", "--class", "io.railyard.jobs.Main", \
  "--driver-java-options", "-Duser.timezone=UTC -Dlog4j2.configurationFile=file:/opt/railyard/log4j2.properties", \
  "--driver-class-path", "/opt/railyard/lib/*", \
  "--conf", "spark.ui.enabled=false", "--conf", "spark.sql.shuffle.partitions=8", \
  "local:///opt/railyard/lib/spark-jobs.jar"]
