package io.railyard.sim.publish;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.railyard.contracts.Contract;
import io.railyard.sim.feed.Dispatch;
import io.railyard.sim.feed.DispatchRequest;
import io.railyard.sim.feed.FeedItem;
import io.railyard.sim.feed.Target;
import io.railyard.sim.model.Network;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The snow of a scenario must reach the weather service, or nobody could find out why the trains were late. */
class WeatherTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final List<String> calls = new ArrayList<>();
    private int answer = 201;
    private HttpServer wiremock;

    @BeforeEach
    void start() throws IOException {
        wiremock = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        wiremock.createContext("/", exchange -> {
            try (exchange) {
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                calls.add(exchange.getRequestMethod() + " " + exchange.getRequestURI() + " " + body);
                exchange.sendResponseHeaders(answer, -1);
            }
        });
        wiremock.start();
    }

    @AfterEach
    void stop() {
        wiremock.stop(0);
    }

    private static Dispatch dispatch(String scenario) {
        return Dispatch.prepare(
                new DispatchRequest(scenario, LocalDate.of(2026, 3, 27), 3, 42, "none", Set.of(Target.WEATHER)));
    }

    private Endpoints endpoints() {
        String url = "http://127.0.0.1:" + wiremock.getAddress().getPort();
        return Endpoints.fromEnvironment(Map.of("SIM_WEATHER_URL", url));
    }

    private static JsonNode mapping(FeedItem item) throws IOException {
        return JSON.readTree(((FeedItem.WeatherAnswer) item).mapping());
    }

    @Test
    void itSnowsWhereAndWhenTheScenarioSaysSo() throws IOException {
        List<FeedItem> items = dispatch("storm").items();
        assertThat(items).hasSize(7);
        JsonNode query = mapping(items.getFirst()).at("/request/queryParameters");
        String hours = query.at("/start_hour/matches").asText();
        // Hours 42 to 65 from midnight in Warsaw, asked for in UTC. The clocks change in the second night.
        assertThat("2026-03-28T17:00").matches(hours);
        assertThat("2026-03-29T16:00").matches(hours);
        assertThat(List.of("2026-03-28T16:00", "2026-03-29T17:00")).noneMatch(hour -> hour.matches(hours));
        String latitude = query.at("/latitude/matches").asText();
        String eastfield = String.valueOf(Network.load().locations().stream()
                .filter(location -> location.id() == 2)
                .findFirst()
                .orElseThrow()
                .latitude());
        assertThat(eastfield).matches(latitude);
        assertThat(eastfield + "00").matches(latitude);
        assertThat(eastfield.replace('.', '5')).doesNotMatch(latitude);
        assertThat(dispatch("dst_weekend").items()).isEmpty();
    }

    @Test
    void theAnswerKeepsTheContractOfTheWeatherService() throws IOException {
        String answer = mapping(dispatch("storm").items().getFirst())
                .at("/response/body")
                .asText()
                .replace("{{request.query.latitude}}", "52.1")
                .replace("{{request.query.longitude}}", "21.0")
                .replace("{{request.query.start_hour}}", "2026-03-28T17:00");
        assertThat(Contract.named("weather.open-meteo-hourly").violations(answer.getBytes(StandardCharsets.UTF_8)))
                .isEmpty();
        assertThat(JSON.readTree(answer).at("/hourly/snowfall/0").asDouble()).isGreaterThan(1);
    }

    @Test
    void theWeatherOfTheScenarioBeforeIsForgotten() throws Exception {
        try (Publisher publisher = endpoints().connect(Target.WEATHER)) {
            for (FeedItem item : dispatch("storm").items()) {
                publisher.publish(item);
            }
        }
        assertThat(calls).hasSize(8);
        assertThat(calls.getFirst())
                .startsWith("POST /__admin/mappings/remove-by-metadata")
                .contains(FeedItem.WeatherAnswer.METADATA.get("source"));
        assertThat(calls.subList(1, 8)).allMatch(call -> call.startsWith("POST /__admin/mappings {"));
    }

    @Test
    void aRefusalIsAnError() {
        answer = 422;
        assertThatThrownBy(() -> endpoints().connect(Target.WEATHER))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("the weather service refused: HTTP 422");
    }

    @Test
    void anInterruptionIsPassedOn() {
        Thread.currentThread().interrupt();
        assertThatThrownBy(() -> endpoints().connect(Target.WEATHER)).isInstanceOf(IOException.class);
        assertThat(Thread.interrupted()).isTrue();
    }

    @Test
    void inADirectoryItIsAFileToLookAt(@TempDir Path root) throws Exception {
        Broadcast.send(dispatch("storm"), Endpoints.directory(root), Pacer.IMMEDIATE);
        List<String> lines = Files.readAllLines(root.resolve("weather/mappings.jsonl"));
        assertThat(lines).hasSize(7);
        assertThat(JSON.readTree(lines.getFirst()).at("/mapping/name").asText()).startsWith("snow at ");
    }
}
