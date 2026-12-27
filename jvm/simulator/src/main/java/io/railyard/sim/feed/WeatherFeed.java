package io.railyard.sim.feed;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.railyard.sim.model.Network;
import io.railyard.sim.model.Scenario;
import io.railyard.sim.model.World;
import java.nio.charset.StandardCharsets;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Bad weather, as instructions for the WireMock that plays the weather service. Without any it answers with calm
 * weather, so only what a scenario says about snow has to be announced.
 */
final class WeatherFeed {

    private static final DateTimeFormatter HOUR = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:00");
    private static final ObjectMapper JSON = new ObjectMapper();

    /** The same shape as the answer in {@code infra/wiremock}. The place and the hour are those of the question. */
    private static final String SNOW = """
            {"latitude": {{request.query.latitude}}, "longitude": {{request.query.longitude}}, "utc_offset_seconds": 0, \
            "timezone": "UTC", "hourly": {"time": ["{{request.query.start_hour}}"], "temperature_2m": [-6.0], \
            "precipitation": [2.5], "snowfall": [3.0], "wind_speed_10m": [45.0]}}""";

    private WeatherFeed() {}

    /** One instruction for each place with bad weather. */
    static List<FeedItem> items(World world) {
        List<FeedItem> items = new ArrayList<>();
        for (Scenario.Weather weather : world.scenario().weather()) {
            String hours = IntStream.range(weather.fromHour(), weather.toHour())
                    .mapToObj(hour -> HOUR.format(world.hour(hour).atOffset(ZoneOffset.UTC)))
                    .collect(Collectors.joining("|"));
            for (Network.Location location : world.network().locations()) {
                if (weather.locations().contains(location.id())) {
                    items.add(new FeedItem.WeatherAnswer(mapping(location, hours), world.at(0, 0)));
                }
            }
        }
        return items;
    }

    private static byte[] mapping(Network.Location location, String hours) {
        Map<String, Object> query = new LinkedHashMap<>();
        // A number in a URL is text: 52.4 and 52.40 are the same place
        query.put("latitude", Map.of("matches", Pattern.quote(Double.toString(location.latitude())) + "0*"));
        query.put("longitude", Map.of("matches", Pattern.quote(Double.toString(location.longitude())) + "0*"));
        query.put("start_hour", Map.of("matches", hours));
        Map<String, Object> mapping = new LinkedHashMap<>();
        mapping.put("name", "snow at " + location.name());
        mapping.put("priority", 1);
        mapping.put("metadata", FeedItem.WeatherAnswer.METADATA);
        mapping.put("request", Map.of("method", "GET", "urlPath", "/v1/forecast", "queryParameters", query));
        mapping.put(
                "response",
                Map.of(
                        "status",
                        200,
                        "transformers",
                        List.of("response-template"),
                        "headers",
                        Map.of("Content-Type", "application/json"),
                        "body",
                        SNOW));
        try {
            return JSON.writeValueAsString(mapping).getBytes(StandardCharsets.UTF_8);
        } catch (JsonProcessingException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
