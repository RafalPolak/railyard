package io.railyard.sim;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.railyard.sim.feed.Dispatch;
import io.railyard.sim.feed.DispatchRequest;
import io.railyard.sim.feed.Target;
import io.railyard.sim.model.Rng;
import io.railyard.sim.publish.Broadcast;
import io.railyard.sim.publish.Endpoints;
import io.railyard.sim.publish.Pacer;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.LocalDate;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.Spec;

/**
 * The command line. The last line on stdout is a JSON object and logs go to stderr, as for every other job (ADR-0007).
 */
@Command(name = "railyard-sim", description = "Simulates a freight network and the feeds it produces.")
public final class Main {

    private final Map<String, String> environment;
    private final Clock clock;

    @Spec
    private CommandSpec spec;

    Main(Map<String, String> environment, Clock clock) {
        this.environment = environment;
        this.clock = clock;
    }

    public static void main(String[] args) {
        System.exit(commandLine(System.getenv(), Clock.systemUTC()).execute(args));
    }

    static CommandLine commandLine(Map<String, String> environment, Clock clock) {
        return new CommandLine(new Main(environment, clock))
                .setCaseInsensitiveEnumValuesAllowed(true)
                .setExecutionExceptionHandler((problem, command, parsed) -> {
                    command.getErr().println(problem.getMessage());
                    return problem instanceof IllegalArgumentException
                            ? CommandLine.ExitCode.USAGE
                            : CommandLine.ExitCode.SOFTWARE;
                });
    }

    /** What to simulate. Shared by the commands. */
    static final class Selection {

        @Option(names = "--scenario", defaultValue = "dst_weekend", description = "Default: ${DEFAULT-VALUE}")
        private String scenario;

        @Option(names = "--days", defaultValue = "3", description = "1 to 14. Default: ${DEFAULT-VALUE}")
        private int days;

        @Option(names = "--seed", defaultValue = "42", description = "Default: ${DEFAULT-VALUE}")
        private long seed;

        @Option(names = "--faults", description = "none, mild or harsh. Default: what the scenario says")
        private String faults;

        @Option(names = "--targets", split = ",", description = "Default: all of ${COMPLETION-CANDIDATES}")
        private Set<Target> targets;

        @Option(names = "--volume", defaultValue = "1", description = "Times the usual number of wagons. Up to 20")
        private int volume;

        private DispatchRequest from(LocalDate start) {
            return new DispatchRequest(scenario, start, days, seed, faults, targets, volume);
        }
    }

    @Command(name = "generate", description = "Publishes a whole scenario at once, to the servers or to a directory.")
    int generate(
            @CommandLine.Mixin Selection selection,
            @Option(names = "--start", defaultValue = "2026-03-27", description = "Default: ${DEFAULT-VALUE}")
                    LocalDate start,
            @Option(names = "--out", description = "Write files here instead of using the servers") Path out)
            throws IOException, InterruptedException {
        Dispatch dispatch = Dispatch.prepare(selection.from(start));
        Endpoints endpoints = out == null ? Endpoints.fromEnvironment(environment) : Endpoints.directory(out);
        Broadcast.send(dispatch, endpoints, Pacer.IMMEDIATE);
        if (out != null) {
            Files.writeString(
                    out.resolve("summary.json"),
                    new ObjectMapper().valueToTree(dispatch.summary()).toPrettyString() + "\n");
            Files.writeString(out.resolve("SHA256SUMS"), checksums(out));
        }
        return finish(dispatch);
    }

    @Command(name = "run", description = "Plays a scenario that starts today on the real clock, or faster.")
    int run(
            @CommandLine.Mixin Selection selection,
            @Option(names = "--speed", defaultValue = "1", description = "60 = an hour per minute") double speed)
            throws IOException, InterruptedException {
        if (speed <= 0) {
            throw new IllegalArgumentException("speed must be positive");
        }
        Dispatch dispatch = Dispatch.prepare(selection.from(LocalDate.now(clock)));
        Broadcast.send(dispatch, Endpoints.fromEnvironment(environment), Pacer.realTime(clock, speed));
        return finish(dispatch);
    }

    @Command(name = "serve", description = "Waits for scenarios on an HTTP API. Used by ry03_scenario_dispatcher.")
    int serve(@Option(names = "--port", defaultValue = "8080") int port) throws IOException, InterruptedException {
        Endpoints endpoints = Endpoints.fromEnvironment(environment);
        try (AdminApi api = AdminApi.start(port, request -> {
            Dispatch dispatch = Dispatch.prepare(request);
            Broadcast.send(dispatch, endpoints, Pacer.IMMEDIATE);
            return dispatch.summary();
        })) {
            out().println("listening on port " + api.port());
            Thread.currentThread().join();
        }
        return CommandLine.ExitCode.OK;
    }

    private int finish(Dispatch dispatch) {
        out().println(new ObjectMapper()
                .createObjectNode()
                .put("status", "OK")
                .put("job", "railyard-sim")
                .set("summary", new ObjectMapper().valueToTree(dispatch.summary())));
        return CommandLine.ExitCode.OK;
    }

    private PrintWriter out() {
        return spec.commandLine().getOut();
    }

    /** In the format of {@code sha256sum}, for every file under the directory. */
    private static String checksums(Path root) throws IOException {
        List<Path> files;
        try (Stream<Path> tree = Files.walk(root)) {
            files = tree.filter(Files::isRegularFile)
                    .filter(file -> !file.equals(root.resolve("SHA256SUMS")))
                    .toList();
        }
        StringBuilder sums = new StringBuilder();
        for (String name : files.stream()
                .map(file -> root.relativize(file).toString().replace('\\', '/'))
                .sorted()
                .toList()) {
            sums.append(HexFormat.of().formatHex(Rng.sha256(Files.readAllBytes(root.resolve(name)))))
                    .append("  ")
                    .append(name)
                    .append('\n');
        }
        return sums.toString();
    }
}
