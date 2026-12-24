package io.railyard.sim.model;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;

/** Reads the YAML files of {@code /sim}. Unknown keys are errors, so a typo cannot silently do nothing. */
final class Config {

    static final ObjectMapper YAML = YAMLMapper.builder()
            .addModule(new JavaTimeModule())
            .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .build();

    private Config() {}

    static JsonNode read(String name) {
        try (InputStream stream = Config.class.getResourceAsStream("/sim/" + name)) {
            return YAML.readTree(stream);
        } catch (IOException broken) {
            throw new UncheckedIOException("cannot read sim/" + name, broken);
        }
    }
}
