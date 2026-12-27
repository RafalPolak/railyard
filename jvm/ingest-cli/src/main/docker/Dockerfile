# Build context: jvm/ingest-cli/build/install/ingest-cli, made by `gradle :ingest-cli:installDist`.
FROM eclipse-temurin:21.0.13.1_2-jre-noble@sha256:24993b031606539deb2743c4623a63285995177fcabbf8f99378a241dddab5f7

# Writable for nobody but root: a file from Windows would be writable for everybody.
COPY --chmod=755 lib /app/lib

ENV TZ=UTC
USER 10001
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=70", "-XX:TieredStopAtLevel=1", "-Duser.timezone=UTC", "-cp", "/app/lib/*", "io.railyard.ingest.Main"]
