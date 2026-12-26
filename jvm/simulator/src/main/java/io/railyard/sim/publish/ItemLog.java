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

/** A file instead of Kafka or a database: one JSON line per item. */
final class ItemLog implements Publisher {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final Writer writer;

    ItemLog(Path file) throws IOException {
        Files.createDirectories(file.getParent());
        writer = Files.newBufferedWriter(file);
    }

    @Override
    public void publish(FeedItem item) throws IOException {
        Map<String, Object> line = new LinkedHashMap<>();
        switch (item) {
            case FeedItem.Message message -> {
                line.put("topic", message.topic());
                line.put("key", message.key());
                line.put("schema_version", message.schemaVersion());
                // As text, because it may not even be JSON
                line.put("value", new String(message.value(), StandardCharsets.UTF_8));
            }
            case FeedItem.RowChange change -> {
                line.put("table", change.table());
                line.put("deletion", change.deletion());
                line.put("values", change.values());
            }
            case FeedItem.WeatherAnswer answer -> line.put("mapping", JSON.readTree(answer.mapping()));
            case FeedItem.RemoteFile file -> throw new IllegalArgumentException("a file is not a line: " + file.path());
        }
        writer.write(JSON.writeValueAsString(line) + "\n");
    }

    @Override
    public void close() throws IOException {
        writer.close();
    }
}
