# Build context: jvm/spark-jobs/build/install/spark-jobs, made by `gradle :spark-jobs:installDist`.
# Build the base image first: docker/spark-base.Dockerfile
ARG BASE=railyard/spark-base:dev
FROM ${BASE}

COPY *.jar lib/*.jar /opt/railyard/lib/
COPY log4j2.properties /opt/railyard/

# As in the base image. Written down, so that a change there cannot make us root.
USER 185

# The class path is given to the driver directly: in local mode there is nobody to ship jars to. For the same reason
# nobody else needs the ports of the driver, so it only listens to itself.
ENTRYPOINT ["spark-submit", "--master", "local[*]", "--class", "io.railyard.jobs.Main", \
  "--driver-java-options", "-Duser.timezone=UTC -Dlog4j2.configurationFile=file:/opt/railyard/log4j2.properties", \
  "--driver-class-path", "/opt/railyard/lib/*", \
  "--conf", "spark.driver.bindAddress=127.0.0.1", "--conf", "spark.driver.host=127.0.0.1", \
  "--conf", "spark.ui.enabled=false", "--conf", "spark.sql.shuffle.partitions=8", \
  "local:///opt/railyard/lib/spark-jobs.jar"]
