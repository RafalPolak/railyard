# Build context: jvm/simulator/build/install/simulator, made by `gradle :simulator:installDist`.
FROM eclipse-temurin:21.0.13.1_2-jre-noble

RUN useradd --system --uid 10001 railyard
COPY lib /app/lib

ENV TZ=UTC
USER 10001
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=70", "-Duser.timezone=UTC", "-cp", "/app/lib/*", "io.railyard.sim.Main"]
CMD ["serve"]
