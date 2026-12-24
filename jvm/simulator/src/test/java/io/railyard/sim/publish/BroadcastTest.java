package io.railyard.sim.publish;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.railyard.sim.feed.Dispatch;
import io.railyard.sim.feed.DispatchRequest;
import io.railyard.sim.feed.FeedItem;
import io.railyard.sim.feed.Target;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BroadcastTest {

    private static final Dispatch DISPATCH =
            Dispatch.prepare(new DispatchRequest("schema_drift", LocalDate.of(2026, 3, 27), 2, 1, "none", null));
    private static final Instant NOW = Instant.parse("2026-03-27T10:00:00Z");

    @TempDir
    private Path root;

    private static FeedItem.Message message(String value) {
        return new FeedItem.Message("t", "k", 2, value.getBytes(StandardCharsets.UTF_8), NOW);
    }

    private static MockProducer<String, byte[]> producer(boolean autoComplete) {
        return new MockProducer<>(autoComplete, null, new StringSerializer(), new ByteArraySerializer());
    }

    @Test
    void everythingIsPublishedAndTheTruthLiesElsewhere() throws Exception {
        Broadcast.send(DISPATCH, Endpoints.directory(root), Pacer.IMMEDIATE);
        for (FeedItem item : DISPATCH.items()) {
            if (item instanceof FeedItem.RemoteFile file) {
                assertThat(root.resolve(file.target().toString()).resolve(file.path()))
                        .hasBinaryContent(file.content());
            }
        }
        List<String> lines = Files.readAllLines(root.resolve("kafka/messages.jsonl"));
        assertThat(lines).hasSize((int) DISPATCH.items().stream()
                .filter(item -> item.target() == Target.KAFKA)
                .count());
        JsonNode last = new ObjectMapper().readTree(lines.getLast());
        assertThat(last.get("schema_version").asInt()).isEqualTo(2);
        assertThat(last.get("value").asText()).contains("actual_ts");
        assertThat(root.resolve("truth/schema_drift/wagon_events.csv")).isNotEmptyFile();
    }

    @Test
    void oneDeadTargetDoesNotStopTheOthers() throws Exception {
        Endpoints healthy = Endpoints.directory(root);
        Endpoints twoDown = new Endpoints() {
            @Override
            public Publisher connect(Target target) throws IOException {
                if (target == Target.FTP_A || target == Target.KAFKA) {
                    throw new IOException(target + " is down");
                }
                return healthy.connect(target);
            }

            @Override
            public TruthStore truth() {
                return healthy.truth();
            }
        };
        assertThatThrownBy(() -> Broadcast.send(DISPATCH, twoDown, Pacer.IMMEDIATE))
                .isInstanceOf(IOException.class)
                .hasMessage("ftp_a is down; kafka is down");
        assertThat(root.resolve("registry/ref/manifest.json")).exists();
        assertThat(root.resolve("sftp/outbox")).isNotEmptyDirectory();
    }

    @Test
    void messagesCarryTheirSchemaVersion() throws IOException {
        MockProducer<String, byte[]> producer = producer(true);
        try (KafkaPublisher publisher = new KafkaPublisher(producer)) {
            publisher.publish(message("{}"));
        }
        assertThat(producer.history()).singleElement().satisfies(sent -> {
            assertThat(sent.topic()).isEqualTo("t");
            assertThat(sent.key()).isEqualTo("k");
            assertThat(sent.headers().lastHeader("schema-version").value())
                    .asString()
                    .isEqualTo("2");
        });
        assertThat(producer.closed()).isTrue();
    }

    @Test
    void aRejectedMessageIsNotForgotten() throws IOException {
        MockProducer<String, byte[]> producer = producer(false);
        KafkaPublisher publisher = new KafkaPublisher(producer);
        publisher.publish(message("1"));
        producer.errorNext(new IllegalStateException("disk full"));
        assertThatThrownBy(() -> publisher.publish(message("2"))).hasMessageContaining("disk full");
        producer.completeNext();
        assertThatThrownBy(publisher::close).hasMessageContaining("disk full");
    }

    @Test
    void anUnknownKafkaHostIsAnError() {
        Endpoints endpoints = Endpoints.fromEnvironment(Map.of("SIM_KAFKA_BOOTSTRAP", "nowhere.invalid:9092"));
        assertThatThrownBy(() -> endpoints.connect(Target.KAFKA)).isInstanceOf(RuntimeException.class);
    }

    @Test
    void theClockDecidesWhenItIsNotImmediate() throws InterruptedException {
        List<Instant> wall = new ArrayList<>(List.of(NOW, NOW.plusSeconds(10), NOW.plusSeconds(10)));
        Pacer pacer = Pacer.realTime(wall::removeFirst, 3600);
        long started = System.nanoTime();
        pacer.await(NOW.minusSeconds(3600)); // overdue
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofMillis(900));
        pacer.await(NOW.plus(Duration.ofHours(10)).plusSeconds(720)); // 10.2 s on the wall, and 10 s have passed
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isGreaterThanOrEqualTo(Duration.ofMillis(200));
    }

    @Test
    void theTruthGoesToObjectStorage() throws IOException {
        Map<String, byte[]> stored = new ConcurrentHashMap<>();
        HttpServer s3 = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        s3.createContext("/", exchange -> {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                stored.put(path, exchange.getRequestBody().readAllBytes());
                assertThat(exchange.getRequestHeaders().getFirst("Authorization"))
                        .contains("Credential=key/");
                exchange.sendResponseHeaders(path.startsWith("/truth/") ? 200 : 403, -1);
            }
        });
        s3.start();
        try {
            String url = "http://127.0.0.1:" + s3.getAddress().getPort();
            Map<String, String> settings = Map.of(
                    "SIM_S3_URL", url, "S3_ACCESS_KEY", "key", "S3_SECRET_KEY", "secret", "SIM_TRUTH_BUCKET", "truth");
            byte[] content = "yes".getBytes(StandardCharsets.UTF_8);
            Endpoints.fromEnvironment(settings).truth().put("storm/a.csv", content);
            assertThat(new String(stored.get("/truth/storm/a.csv"), StandardCharsets.UTF_8))
                    .contains("yes");
            assertThatThrownBy(() -> TruthStore.s3(URI.create(url), "key", "secret", "forbidden")
                            .put("x", content))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("cannot store x in forbidden");
        } finally {
            s3.stop(0);
        }
    }
}
