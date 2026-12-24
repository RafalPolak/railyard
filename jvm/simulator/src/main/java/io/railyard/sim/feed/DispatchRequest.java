package io.railyard.sim.feed;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.railyard.sim.model.Scenario;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/**
 * An order to the simulator. Everything that influences the result is in here, so the same request always produces the
 * same bytes.
 *
 * @param faultProfile a profile of {@code sim/faults.yaml}; null = what the scenario suggests
 * @param targets null or empty = all
 */
public record DispatchRequest(
        String scenario,
        @JsonProperty("start_date") LocalDate startDate,
        int days,
        long seed,
        @JsonProperty("fault_profile") String faultProfile,
        Set<Target> targets) {

    private static final int MAX_DAYS = 14;

    /** Collects everything that is wrong, so nobody has to fix a request one error at a time. */
    public DispatchRequest {
        List<String> problems = new ArrayList<>();
        if (scenario == null || !Scenario.NAMES.contains(scenario)) {
            problems.add("scenario must be one of " + Scenario.NAMES);
        } else if (faultProfile == null) {
            faultProfile = Scenario.load(scenario).faults();
        }
        if (startDate == null) {
            problems.add("start_date is missing");
        }
        if (days < 1 || days > MAX_DAYS) {
            problems.add("days must be between 1 and " + MAX_DAYS);
        }
        if (faultProfile != null && !Faults.profiles().containsKey(faultProfile)) {
            problems.add("fault_profile must be one of " + Faults.profiles().keySet());
        }
        if (!problems.isEmpty()) {
            throw new IllegalArgumentException(String.join("; ", problems));
        }
        targets = targets == null || targets.isEmpty() ? EnumSet.allOf(Target.class) : EnumSet.copyOf(targets);
    }
}
