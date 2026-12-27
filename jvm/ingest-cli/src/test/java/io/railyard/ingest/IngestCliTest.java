package io.railyard.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

class IngestCliTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Path SAMPLES = Path.of("../../contracts/samples");

    @TempDir
    private Path directory;

    private final StringWriter stdout = new StringWriter();

    private int execute(Map<String, String> environment, String job, String work, String out) {
        CommandLine command = Main.commandLine(environment).setOut(new PrintWriter(stdout, true));
        return command.execute(
                job,
                "--run-id=dag/run/task/1",
                "--as-of=2026-03-29T06:00:00Z",
                "--params",
                "{\"work\": \"%s\", \"out\": \"%s\"}".formatted(work, out));
    }

    private JsonNode result() throws IOException {
        return JSON.readTree(stdout.toString().lines().toList().getLast());
    }

    private String uri(String name) {
        return directory.resolve(name).toUri().toString();
    }

    private void workList(Iterable<Path> files) throws IOException {
        ArrayNode entries = JSON.createArrayNode();
        for (Path file : files) {
            entries.addObject()
                    .put("file_id", entries.size() + 1)
                    .put("uri", file.toAbsolutePath().normalize().toUri().toString());
        }
        Files.write(
                directory.resolve("work.json"),
                JSON.writeValueAsBytes(JSON.createObjectNode().set("files", entries)));
    }

    /** File name to what the job wrote about it. */
    private Map<String, JsonNode> findings(String list) throws IOException {
        Map<String, JsonNode> findings = new TreeMap<>();
        for (JsonNode file : JSON.readTree(directory.resolve(list).toFile()).get("files")) {
            String uri = file.get("uri").asText();
            findings.put(uri.substring(uri.lastIndexOf('/') + 1), file);
        }
        return findings;
    }

    private static List<Path> samples(String kind) throws IOException {
        try (Stream<Path> files = Files.list(SAMPLES.resolve(kind))) {
            // JSON messages and the reference manifest do not come through the hump
            return files.filter(file -> !file.toString().endsWith(".json"))
                    .sorted()
                    .toList();
        }
    }

    @Test
    void everySampleIsRecognised() throws IOException {
        workList(samples("valid"));
        assertThat(execute(Map.of(), "classify", uri("work.json"), uri("classified.json")))
                .isZero();
        Map<String, JsonNode> files = findings("classified.json");
        assertThat(files)
                .allSatisfy((name, file) -> assertThat(file.has("reason")).isFalse());
        assertThat(files.get("taf.wagon-movement-1.0.xml").get("domain").asText())
                .isEqualTo("wagon_events");
        assertThat(files.get("taf.wagon-movement-1.0.xml").get("schema_version").asText())
                .isEqualTo("1.0");
        assertThat(files.get("csv.partner-b-movements.csv").get("format").asText())
                .isEqualTo("partner_b_csv");
        assertThat(files.get("csv.delay-reports.csv").get("domain").asText()).isEqualTo("delay_reports");
        assertThat(files.get("cif.timetable-1.0.cif").get("domain").asText()).isEqualTo("timetables");
        assertThat(result().get("counts")).hasToString("{\"delay_reports\":1,\"timetables\":1,\"wagon_events\":2}");
        assertThat(result().get("rows_out").asInt()).isEqualTo(4);
    }

    @Test
    void whatNobodyKnowsIsRejectedWithAReason() throws IOException {
        Path empty = Files.createFile(directory.resolve("empty.xml"));
        Path binary = Files.write(directory.resolve("photo.csv"), new byte[] {(byte) 0x89, 'P', 'N', 'G', 13, 10});
        Path shortHd = Files.writeString(directory.resolve("short.cif"), "HD too short\n");
        workList(List.of(empty, binary, shortHd));
        assertThat(execute(Map.of(), "classify", uri("work.json"), uri("classified.json")))
                .isZero();
        Map<String, JsonNode> files = findings("classified.json");
        assertThat(files.get("empty.xml").get("reason").asText()).isEqualTo("EMPTY");
        assertThat(files.get("photo.csv").get("reason").asText()).isEqualTo("UNRECOGNISED");
        assertThat(files.get("photo.csv").get("detail").asText()).isEqualTo("starts with: ?PNG");
        assertThat(files.get("short.cif").get("reason").asText()).isEqualTo("UNRECOGNISED");
        assertThat(result().get("rows_rejected").asInt()).isEqualTo(3);
        assertThat(result().get("status").asText()).isEqualTo("OK");
    }

    @Test
    void validateAcceptsWhatIsWhole() throws IOException {
        workList(samples("valid"));
        execute(Map.of(), "classify", uri("work.json"), uri("classified.json"));
        assertThat(execute(Map.of(), "validate", uri("classified.json"), uri("validated.json")))
                .isZero();
        assertThat(findings("validated.json")).allSatisfy((name, file) -> {
            assertThat(file.get("records").asInt()).isPositive();
            assertThat(file.get("rejects").asInt()).isZero();
            assertThat(file.has("file_id")).isTrue();
        });
        assertThat(result().get("counts")).hasToString("{\"valid\":4}");
    }

    @Test
    void validateRefusesWhatIsBroken() throws IOException {
        List<Path> broken = samples("invalid").stream()
                .filter(file -> Stream.of(
                                "truncated", "no-trailer", "no-offset", "unknown-event", "utf8", "no-terminus")
                        .anyMatch(file.toString()::contains))
                .toList();
        workList(broken);
        execute(Map.of(), "classify", uri("work.json"), uri("classified.json"));
        assertThat(execute(Map.of(), "validate", uri("classified.json"), uri("validated.json")))
                .isZero();
        Map<String, String> reasons = new TreeMap<>();
        findings("validated.json")
                .forEach((name, file) -> reasons.put(name, file.path("reason").asText()));
        assertThat(reasons)
                .isEqualTo(Map.of(
                        "cif.timetable-1.0.no-trailer.cif", "TRUNCATED",
                        "cif.timetable-1.0.no-terminus.cif", "MALFORMED",
                        "csv.partner-b-movements.utf8.csv", "WRONG_ENCODING",
                        "taf.wagon-movement-1.0.no-offset.xml", "MALFORMED",
                        "taf.wagon-movement-1.0.truncated.xml", "TRUNCATED",
                        "taf.wagon-movement-1.0.unknown-event.xml", "MALFORMED"));
    }

    @Test
    void badRecordsAreCountedButDoNotCondemnTheFile() throws IOException {
        Path file = directory.resolve("delays.csv");
        String sample = Files.readString(SAMPLES.resolve("valid/csv.delay-reports.csv"));
        Files.writeString(file, sample + "60100,2026-03-28,NRTHGTY,1,2,0,61,RU,2026-03-31T03:00:00Z\n");
        workList(List.of(file));
        execute(Map.of(), "classify", uri("work.json"), uri("classified.json"));
        execute(Map.of(), "validate", uri("classified.json"), uri("validated.json"));
        JsonNode found = findings("validated.json").get("delays.csv");
        assertThat(found.get("records").asInt()).isEqualTo(2);
        assertThat(found.get("rejects").asInt()).isEqualTo(1);
    }

    @Test
    void anUnknownSchemaVersionIsRefused() throws IOException {
        Path file = directory.resolve("future.xml");
        Files.writeString(
                file,
                Files.readString(SAMPLES.resolve("valid/taf.wagon-movement-1.0.xml"))
                        .replace("wagon-movement:1.0", "wagon-movement:2.0"));
        workList(List.of(file));
        execute(Map.of(), "classify", uri("work.json"), uri("classified.json"));
        execute(Map.of(), "validate", uri("classified.json"), uri("validated.json"));
        assertThat(findings("validated.json").get("future.xml").get("detail").asText())
                .isEqualTo("there is no agreement about version 2.0");
    }

    /** XXE: a partner could make us read our own files, or call servers that only we can reach. */
    @Test
    void aFileCannotSendUsElsewhere() throws IOException {
        AtomicInteger calls = new AtomicInteger();
        HttpServer elsewhere = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        elsewhere.createContext("/", exchange -> {
            try (exchange) {
                calls.incrementAndGet();
                exchange.sendResponseHeaders(200, -1);
            }
        });
        elsewhere.start();
        try {
            Path file = directory.resolve("curious.xml");
            String address = "http://127.0.0.1:" + elsewhere.getAddress().getPort() + "/any.dtd";
            Files.writeString(
                    file,
                    Files.readString(SAMPLES.resolve("valid/taf.wagon-movement-1.0.xml"))
                            .replaceFirst("\\?>", "?><!DOCTYPE WagonMovementMessage SYSTEM \"" + address + "\">"));
            workList(List.of(file));
            execute(Map.of(), "classify", uri("work.json"), uri("classified.json"));
            assertThat(execute(Map.of(), "validate", uri("classified.json"), uri("validated.json")))
                    .isZero();
        } finally {
            elsewhere.stop(0);
        }
        assertThat(calls).hasValue(0);
        JsonNode found = findings("validated.json").get("curious.xml");
        assertThat(found.path("reason").asText()).isEqualTo("MALFORMED");
        assertThat(found.path("detail").asText()).contains("found: DTD");
    }

    @Test
    void nothingToDoHasItsOwnExitCode() throws IOException {
        workList(List.of());
        assertThat(execute(Map.of(), "classify", uri("work.json"), uri("out.json")))
                .isEqualTo(Main.NO_NEW_DATA);
        assertThat(result().get("status").asText()).isEqualTo("NO_DATA");
    }

    @Test
    void troubleWithTheStorageIsNotTheFilesFault() throws IOException {
        workList(List.of(directory.resolve("gone.xml")));
        assertThat(execute(Map.of(), "classify", uri("work.json"), uri("out.json")))
                .isEqualTo(1);
        assertThat(directory.resolve("out.json")).doesNotExist();
        assertThat(execute(Map.of(), "classify", uri("no-list.json"), uri("out.json")))
                .isEqualTo(1);
        assertThat(stdout.toString()).isEmpty();
    }

    @Test
    void filesInObjectStorage() throws IOException {
        Map<String, byte[]> objects = new ConcurrentHashMap<>();
        objects.put("/landing/in/a.csv", Files.readAllBytes(SAMPLES.resolve("valid/csv.delay-reports.csv")));
        objects.put(
                "/landing/work.json",
                "{\"files\":[{\"uri\":\"s3://landing/in/a.csv\"}]}".getBytes(StandardCharsets.UTF_8));
        HttpServer s3 = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        s3.createContext("/", exchange -> {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                boolean put = exchange.getRequestMethod().equals("PUT");
                byte[] body = objects.get(path);
                if (put && !path.contains("read-only")) {
                    objects.put(path, exchange.getRequestBody().readAllBytes());
                    exchange.sendResponseHeaders(200, -1);
                } else if (put || body == null) {
                    exchange.sendResponseHeaders(put ? 403 : 404, -1);
                } else {
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                }
            }
        });
        s3.start();
        System.setProperty("aws.accessKeyId", "key");
        System.setProperty("aws.secretAccessKey", "secret");
        try {
            Map<String, String> environment = Map.of(
                    "LAKE_S3_ENDPOINT", "http://127.0.0.1:" + s3.getAddress().getPort());
            assertThat(execute(environment, "classify", "s3://landing/work.json", "s3://landing/out.json"))
                    .isZero();
            assertThat(new String(objects.get("/landing/out.json"), StandardCharsets.UTF_8))
                    .contains("delay_csv");
            assertThat(execute(environment, "classify", "s3://landing/work.json", "s3://landing/read-only.json"))
                    .isEqualTo(1);
            assertThat(execute(environment, "classify", "s3://landing/missing.json", "s3://landing/out.json"))
                    .isEqualTo(1);
        } finally {
            s3.stop(0);
        }
    }

    /** What the program writes to stderr when it runs as a process of its own, as in the container. */
    private String logs(String format) throws IOException, InterruptedException {
        workList(samples("valid"));
        Path logs = directory.resolve("logs.txt");
        ProcessBuilder program = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp",
                        System.getProperty("java.class.path"),
                        Main.class.getName(),
                        "classify",
                        "--run-id=dag/run/task/1",
                        "--params={\"work\": \"%s\", \"out\": \"%s\"}".formatted(uri("work.json"), uri("out.json")))
                .redirectError(logs.toFile());
        program.environment().put("RAILYARD_LOG_FORMAT", format);
        Process process = program.start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(process.waitFor()).isZero();
        // stdout belongs to the result, whatever the logging library wants to tell us.
        assertThat(output.lines()).singleElement().asString().startsWith("{\"status\":\"OK\"");
        return Files.readString(logs);
    }

    @Test
    void logsForPeople() throws IOException, InterruptedException {
        assertThat(logs("text"))
                .contains("INFO  Main - classify for dag/run/task/1, with", "INFO  Main - 4 files after");
    }

    @Test
    void logsForALogCollector() throws IOException, InterruptedException {
        List<String> lines = logs("json").lines().toList();
        assertThat(lines).hasSizeGreaterThan(1).allSatisfy(line -> {
            JsonNode entry = JSON.readTree(line);
            assertThat(entry.at("/mdc/run").asText()).isEqualTo("dag/run/task/1");
            assertThat(entry.path("formattedMessage").asText()).isNotEmpty();
        });
    }

    @Test
    void withoutAnEndpointItIsTheRealS3() {
        try (Storage storage = Storage.s3(Map.of("AWS_REGION", "eu-central-1"))) {
            assertThat(storage).isNotNull();
        }
    }
}
