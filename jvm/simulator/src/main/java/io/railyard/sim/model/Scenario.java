package io.railyard.sim.model;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.util.List;

/**
 * What is special about a simulated period, from {@code sim/scenarios/<name>.yaml}. Hours count from the start.
 *
 * @param faults the fault profile to use unless the request names another
 * @param trainRunningV2FromHour when the train describer switches to message schema v2; null = never
 */
public record Scenario(
        String name,
        String description,
        String faults,
        List<Weather> weather,
        List<Outage> outages,
        Integer trainRunningV2FromHour) {

    public static final List<String> NAMES =
            List.of("normal_week", "dst_weekend", "storm", "partner_outage", "schema_drift");

    /** Bad weather multiplies the delay probability and favours the causes that weather makes worse. */
    public record Weather(String condition, List<Integer> locations, int fromHour, int toHour, double delayFactor) {}

    /** The partner's systems are down: nothing is reported, and everything is reported afterwards. */
    public record Outage(String reporter, int fromHour, int toHour) {}

    public Scenario {
        weather = weather == null ? List.of() : List.copyOf(weather);
        outages = outages == null ? List.of() : List.copyOf(outages);
    }

    /** One of {@link #NAMES}. */
    public static Scenario load(String name) {
        if (!NAMES.contains(name)) {
            throw new IllegalArgumentException("unknown scenario '" + name + "', choose one of " + NAMES);
        }
        JsonNode yaml = Config.read("scenarios/" + name + ".yaml");
        return Config.YAML.convertValue(((ObjectNode) yaml).put("name", name), Scenario.class);
    }

    /** How much more likely delays are at a place, {@code sinceStart} into the scenario. 1 = ordinary weather. */
    double delayFactor(int locationId, Duration sinceStart) {
        return weather.stream()
                .filter(w -> w.locations.contains(locationId))
                .filter(w -> sinceStart.toHours() >= w.fromHour && sinceStart.toHours() < w.toHour)
                .mapToDouble(Weather::delayFactor)
                .findFirst()
                .orElse(1);
    }
}
