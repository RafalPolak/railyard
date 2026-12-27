package io.railyard.sim.feed;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.railyard.domain.LocationCode;
import io.railyard.sim.model.History.Passing;
import io.railyard.sim.model.Rng;
import io.railyard.sim.model.World;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The train describer: a message for every train at every timing point, seconds after it happened. */
final class TrainRunningFeed {

    private static final String TOPIC = "train-running.v1";
    private static final ObjectMapper JSON = new ObjectMapper();

    private TrainRunningFeed() {}

    /** One message for every time that a train is seen, sometimes twice, late or cut off. */
    static List<FeedItem> items(World world, Faults faults) {
        Rng rng = Rng.of(world.seed(), "train-describer");
        Integer newSchema = world.scenario().trainRunningV2FromHour();
        Instant v2From = newSchema == null ? Instant.MAX : world.hour(newSchema);
        List<FeedItem> items = new ArrayList<>();
        for (Passing passing : world.history().passings()) {
            String key = passing.run().uid().toString();
            String id = key + "#" + passing.stop() + "-" + passing.kind();
            Instant reportedAt = passing.actual().plus(rng.between(Duration.ofSeconds(1), Duration.ofSeconds(9)));
            Instant sent = faults.strike(Fault.OUT_OF_ORDER, id)
                    ? reportedAt.plus(faults.rng().between(Duration.ofMinutes(1), Duration.ofMinutes(30)))
                    : reportedAt;
            int version = passing.actual().isBefore(v2From) ? 1 : 2;
            byte[] value = message(id, passing, reportedAt, version);
            FeedItem.Message message = new FeedItem.Message(TOPIC, key, version, value, sent);
            items.add(message);
            if (faults.strike(Fault.DUPLICATE, id)) {
                items.add(message);
            }
            if (faults.strike(Fault.POISON_MESSAGE, id)) {
                byte[] poison = Arrays.copyOf(value, value.length / 2);
                items.add(new FeedItem.Message(TOPIC, key, version, poison, sent));
            }
        }
        return items;
    }

    private static byte[] message(String id, Passing passing, Instant reportedAt, int version) {
        LocationCode location = passing.location().locationCode();
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("message_id", id);
        fields.put("train_number", passing.run().uid().trainNumber());
        fields.put(
                "origin_departure_date",
                passing.run().uid().originDepartureDate().toString());
        fields.put(
                "location",
                version == 1
                        ? location.toString()
                        : Map.of("country", location.country(), "code", location.primaryCode()));
        fields.put("event_type", passing.kind().name());
        fields.put(version == 1 ? "event_ts" : "actual_ts", passing.actual().toString());
        fields.put("reported_at", reportedAt.toString());
        return JSON.valueToTree(fields).toString().getBytes(StandardCharsets.UTF_8);
    }
}
