package io.railyard.contracts;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.InputFormat;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import javax.xml.XMLConstants;
import javax.xml.transform.stream.StreamSource;
import javax.xml.validation.SchemaFactory;
import org.xml.sax.SAXException;

/**
 * One contract from {@code /contracts}, able to say what is wrong with a file. Finding a contract compiles its schema,
 * so keep it when there are many files to check.
 */
@FunctionalInterface
public interface Contract {

    ObjectMapper JSON = new ObjectMapper();

    /** What is wrong with the file; empty if it satisfies the contract. */
    List<String> violations(byte[] content);

    /**
     * Finds a contract by the names used in {@code contracts/samples}: {@code taf.wagon-movement-1.0},
     * {@code csv.<name>}, {@code train-running.v1}, {@code reference.manifest} or {@code cif.timetable-1.0}.
     */
    static Contract named(String name) {
        int dot = name.indexOf('.');
        String path = name.substring(0, dot) + "/" + name.substring(dot + 1);
        return switch (name.substring(0, dot)) {
            case "taf" -> xml(resource(path + ".xsd"));
            case "csv" -> csv(resource(path + ".schema.json"));
            case "cif" -> fixedWidth(json(resource(path + ".layout.json")));
            default -> {
                Schema schema = jsonSchema(resource(path + ".schema.json"));
                yield content -> check(schema, new String(content, StandardCharsets.UTF_8));
            }
        };
    }

    private static Contract xml(byte[] xsd) {
        javax.xml.validation.Schema schema;
        try {
            SchemaFactory factory = SchemaFactory.newInstance(XMLConstants.W3C_XML_SCHEMA_NS_URI);
            factory.setProperty(XMLConstants.ACCESS_EXTERNAL_DTD, "");
            factory.setProperty(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
            schema = factory.newSchema(new StreamSource(new ByteArrayInputStream(xsd)));
        } catch (SAXException broken) {
            throw new IllegalStateException("the contract itself is broken", broken);
        }
        return content -> {
            try {
                schema.newValidator().validate(new StreamSource(new ByteArrayInputStream(content)));
                return List.of();
            } catch (SAXException invalid) {
                return List.of(invalid.getMessage());
            } catch (IOException impossible) {
                throw new UncheckedIOException(impossible);
            }
        };
    }

    private static Contract csv(byte[] definition) {
        Schema schema = jsonSchema(definition);
        JsonNode format = json(definition).get("x-csv");
        List<String> columns = new ArrayList<>();
        format.get("columns").forEach(column -> columns.add(column.asText()));
        String delimiter = format.get("delimiter").asText();
        String lineEnd = format.get("lineEnding").asText().equals("CRLF") ? "\r\n" : "\n";
        Charset charset = Charset.forName(format.get("encoding").asText());
        return content -> {
            String text;
            try {
                text = charset.newDecoder().decode(ByteBuffer.wrap(content)).toString();
            } catch (CharacterCodingException undecodable) {
                return List.of("not " + charset);
            }
            if (!text.endsWith(lineEnd)) {
                return List.of("the last line does not end with " + format.get("lineEnding"));
            }
            List<String> lines = List.of(text.split(lineEnd, -1));
            if (!lines.getFirst().equals(String.join(delimiter, columns))) {
                return List.of("unexpected header: " + lines.getFirst());
            }
            List<String> found = new ArrayList<>();
            for (int line = 1; line < lines.size() - 1; line++) {
                String[] cells = lines.get(line).split(Pattern.quote(delimiter), -1);
                if (cells.length != columns.size()) {
                    found.add("line " + (line + 1) + ": " + cells.length + " columns");
                    continue;
                }
                Map<String, String> row = new LinkedHashMap<>();
                for (int column = 0; column < cells.length; column++) {
                    row.put(columns.get(column), cells[column]);
                }
                String where = "line " + (line + 1) + ": ";
                check(schema, toJson(row)).forEach(problem -> found.add(where + problem));
            }
            return found;
        };
    }

    private static Contract fixedWidth(JsonNode layout) {
        int length = layout.get("recordLength").asInt();
        Map<String, Pattern> patterns = new LinkedHashMap<>();
        layout.findValuesAsText("pattern").forEach(regex -> patterns.put(regex, Pattern.compile(regex)));
        Pattern order = Pattern.compile("(HD )(BS (BX LO (LI )*LT )?)*(ZZ )");
        return content -> {
            String text = new String(content, StandardCharsets.US_ASCII);
            List<String> found = new ArrayList<>();
            StringBuilder types = new StringBuilder();
            int number = 0;
            for (String line : text.split("\n")) {
                number++;
                String type = line.substring(0, Math.min(2, line.length()));
                types.append(type).append(' ');
                JsonNode fields = layout.get("records").get(type);
                if (line.length() != length || fields == null) {
                    found.add("line " + number + ": not a record of " + length + " characters");
                    continue;
                }
                for (JsonNode field : fields) {
                    int start = field.get("start").asInt() - 1;
                    String value =
                            line.substring(start, start + field.get("length").asInt());
                    if (!patterns.get(field.get("pattern").asText())
                            .matcher(value)
                            .matches()) {
                        found.add(
                                "line " + number + ": bad " + field.get("name").asText() + " '" + value + "'");
                    }
                }
            }
            if (!order.matcher(types).matches()) {
                found.add("records are missing or out of order");
            }
            return found;
        };
    }

    private static Schema jsonSchema(byte[] definition) {
        return SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12)
                .getSchema(new String(definition, StandardCharsets.UTF_8));
    }

    private static List<String> check(Schema schema, String json) {
        return schema.validate(json, InputFormat.JSON).stream()
                .map(Object::toString)
                .toList();
    }

    private static JsonNode json(byte[] content) {
        try {
            return JSON.readTree(content);
        } catch (IOException invalid) {
            throw new UncheckedIOException(invalid);
        }
    }

    private static String toJson(Object value) {
        return JSON.valueToTree(value).toString();
    }

    private static byte[] resource(String path) {
        try (InputStream stream = Contract.class.getResourceAsStream("/contracts/" + path)) {
            if (stream == null) {
                throw new IllegalArgumentException("no contract " + path);
            }
            return stream.readAllBytes();
        } catch (IOException unreadable) {
            throw new UncheckedIOException(unreadable);
        }
    }
}
