package io.railyard.sim.publish;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.railyard.sim.feed.FeedItem;
import java.io.IOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/** A file instead of Kafka: one JSON line per message. The value stays text, because it may not even be JSON. */
final class MessageLog implements Publisher {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final Writer writer;

    MessageLog(Path file) throws IOException {
        Files.createDirectories(file.getParent());
        writer = Files.newBufferedWriter(file);
    }

    @Override
    public void publish(FeedItem item) throws IOException {
        FeedItem.Message message = (FeedItem.Message) item;
        Map<String, Object> line = new LinkedHashMap<>();
        line.put("topic", message.topic());
        line.put("key", message.key());
        line.put("schema_version", message.schemaVersion());
        line.put("value", new String(message.value(), StandardCharsets.UTF_8));
        writer.write(JSON.writeValueAsString(line) + "\n");
    }

    @Override
    public void close() throws IOException {
        writer.close();
    }
}
