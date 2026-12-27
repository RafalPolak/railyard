package io.railyard.sim.publish;

import io.railyard.sim.feed.FeedItem;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** Kafka. The train is the key, so all messages about one train stay in order within one partition. */
final class KafkaPublisher implements Publisher {

    private final Producer<String, byte[]> producer;
    private final AtomicReference<Exception> failure = new AtomicReference<>();

    KafkaPublisher(Producer<String, byte[]> producer) {
        this.producer = producer;
    }

    /** Waits for all replicas, and gives up after half a minute instead of trying for ever. */
    static KafkaPublisher connect(String bootstrapServers) {
        return new KafkaPublisher(new KafkaProducer<>(
                Map.of(
                        "bootstrap.servers", bootstrapServers,
                        "acks", "all",
                        "max.block.ms", 15_000,
                        "delivery.timeout.ms", 30_000,
                        "request.timeout.ms", 10_000,
                        "linger.ms", 20),
                new StringSerializer(),
                new ByteArraySerializer()));
    }

    @Override
    public void publish(FeedItem item) throws IOException {
        FeedItem.Message message = (FeedItem.Message) item;
        ProducerRecord<String, byte[]> out = new ProducerRecord<>(message.topic(), message.key(), message.value());
        out.headers()
                .add("schema-version", Integer.toString(message.schemaVersion()).getBytes(StandardCharsets.US_ASCII));
        producer.send(out, (metadata, problem) -> failure.compareAndSet(null, problem));
        failOnProblem();
    }

    @Override
    public void close() throws IOException {
        try (producer) {
            producer.flush();
        }
        failOnProblem();
    }

    /** Sending is asynchronous, so a problem surfaces with a later message or on close, but never gets lost. */
    private void failOnProblem() throws IOException {
        if (failure.get() != null) {
            throw new IOException(
                    "Kafka did not take a message: " + failure.get().getMessage(), failure.get());
        }
    }
}
