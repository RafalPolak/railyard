package io.railyard.sim;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

class MainTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-03-27T10:00:00Z"), ZoneOffset.UTC);
    private static final Path GOLDEN = Path.of("../../data/golden/dst_weekend");

    @TempDir
    private Path out;

    private final StringWriter stdout = new StringWriter();
    private final StringWriter stderr = new StringWriter();

    private int execute(String... args) {
        CommandLine command = Main.commandLine(Map.of(), CLOCK)
                .setOut(new PrintWriter(stdout, true))
                .setErr(new PrintWriter(stderr, true));
        return command.execute(args);
    }

    /** If this fails, the simulator's output changed. If that was the plan: {@code just golden}, and commit. */
    @Test
    void theGoldenScenarioIsStillTheSame() throws IOException {
        assertThat(execute("generate", "--out", out.toString())).isZero();
        assertThat(Files.readString(out.resolve("summary.json")))
                .isEqualTo(Files.readString(GOLDEN.resolve("summary.json")));
        assertThat(Files.readAllLines(out.resolve("SHA256SUMS")))
                .isEqualTo(Files.readAllLines(GOLDEN.resolve("SHA256SUMS")));
        JsonNode result =
                new ObjectMapper().readTree(stdout.toString().lines().toList().getLast());
        assertThat(result.get("status").asText()).isEqualTo("OK");
        assertThat(result.at("/summary/scenario").asText()).isEqualTo("dst_weekend");
    }

    @Test
    void optionsChooseWhatIsGenerated() {
        int code = execute(
                "generate",
                "--scenario=storm",
                "--start=2026-01-10",
                "--days=1",
                "--seed=7",
                "--faults=none",
                "--targets=registry,ftp_a",
                "--out",
                out.toString());
        assertThat(code).isZero();
        assertThat(out.resolve("registry")).exists();
        assertThat(out.resolve("ftp_a")).exists();
        assertThat(out.resolve("sftp")).doesNotExist();
        assertThat(stdout.toString()).contains("\"start_date\":\"2026-01-10\"", "\"seed\":7", "\"faults\":{}");
    }

    @Test
    void mistakesExitWithAMessage() {
        assertThat(execute("generate", "--days=99")).isEqualTo(CommandLine.ExitCode.USAGE);
        assertThat(execute("run", "--speed=0")).isEqualTo(CommandLine.ExitCode.USAGE);
        assertThat(stderr.toString()).contains("days must be between 1 and 14", "speed must be positive");
        assertThat(execute("run", "--days=1")).isEqualTo(CommandLine.ExitCode.SOFTWARE);
        assertThat(stderr.toString()).contains("SIM_S3_URL is not set");
    }

    @Test
    void serveAnswersUntilItIsStopped() throws Exception {
        CompletableFuture<Integer> code = new CompletableFuture<>();
        Thread server = new Thread(() -> code.complete(execute("serve", "--port=0")));
        server.start();
        try {
            Matcher port = null;
            for (int i = 0; i < 500 && (port == null || !port.find()); i++) {
                Thread.sleep(10);
                port = Pattern.compile("listening on port ([0-9]+)").matcher(stdout.toString());
            }
            String url = "http://127.0.0.1:" + port.group(1) + "/runs";
            String order = "{\"request_id\":\"x\",\"scenario\":\"storm\",\"start_date\":\"2026-03-27\",\"days\":1}";
            HttpClient http = HttpClient.newHttpClient();
            http.send(
                    HttpRequest.newBuilder(URI.create(url))
                            .POST(HttpRequest.BodyPublishers.ofString(order))
                            .build(),
                    HttpResponse.BodyHandlers.discarding());
            String run = "";
            for (int i = 0; i < 500 && !run.contains("FAILED"); i++) {
                Thread.sleep(10);
                run = http.send(
                                HttpRequest.newBuilder(URI.create(url + "/x")).build(),
                                HttpResponse.BodyHandlers.ofString())
                        .body();
            }
            assertThat(run).contains("SIM_S3_URL is not set");
        } finally {
            server.interrupt();
        }
        assertThat(code.get(10, TimeUnit.SECONDS)).isEqualTo(CommandLine.ExitCode.SOFTWARE);
    }
}
