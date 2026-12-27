package io.railyard.sim.publish;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.railyard.sim.feed.FeedItem;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;

/**
 * Teaches the WireMock that plays the weather service what a scenario says about the weather. It forgets the weather of
 * the scenario before, so a sunny one after a stormy one is sunny.
 */
final class WeatherPublisher implements Publisher {

    private static final Duration PATIENCE = Duration.ofSeconds(10);

    private final HttpClient http =
            HttpClient.newBuilder().connectTimeout(PATIENCE).build();
    private final URI server;

    private WeatherPublisher(URI server) {
        this.server = server;
    }

    /** Makes the service forget the scenario before. */
    static WeatherPublisher connect(URI server) throws IOException {
        WeatherPublisher publisher = new WeatherPublisher(server);
        byte[] ours =
                new ObjectMapper().writeValueAsBytes(Map.of("matchesJsonPath", "$[?(@.source == 'railyard-sim')]"));
        publisher.post("/__admin/mappings/remove-by-metadata", ours);
        return publisher;
    }

    @Override
    public void publish(FeedItem item) throws IOException {
        post("/__admin/mappings", ((FeedItem.WeatherAnswer) item).mapping());
    }

    private void post(String path, byte[] json) throws IOException {
        HttpRequest request = HttpRequest.newBuilder(server.resolve(path))
                .timeout(PATIENCE)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(json))
                .build();
        try {
            HttpResponse<String> response =
                    http.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() >= 300) {
                throw new IOException(
                        "the weather service refused: HTTP " + response.statusCode() + " " + response.body());
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted", stopped);
        }
    }

    @Override
    public void close() {
        http.close();
    }
}
