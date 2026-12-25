# Build context: jvm/ingest-cli/build/install/ingest-cli, made by `gradle :ingest-cli:installDist`.
FROM eclipse-temurin:21.0.13.1_2-jre-noble

COPY lib /app/lib

ENV TZ=UTC
USER 10001
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=70", "-XX:TieredStopAtLevel=1", "-Duser.timezone=UTC", "-cp", "/app/lib/*", "io.railyard.ingest.Main"]
