package io.railyard.ingest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.railyard.ingest.Classifier.Classification;
import io.railyard.parsers.ContractViolation;
import io.railyard.parsers.Format;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.Spec;

/**
 * {@code classify} and {@code validate}, following the job contract (ADR-0007).
 *
 * <p>Both read a work list, {@code {"files": [{"uri": ..., ...}]}}, and write it again with their findings added to each
 * file. The lists live in object storage, because hundreds of files fit neither on a command line nor in a result line.
 */
@Command(name = "ingest-cli")
public final class Main {

    static final int NO_NEW_DATA = 10;
    private static final int THREADS = 8;
    private static final Logger LOG = LoggerFactory.getLogger(Main.class);
    private static final ObjectMapper JSON = new ObjectMapper();

    private final Function<String, Storage> storages;

    @Spec
    private CommandSpec spec;

    Main(Function<String, Storage> storages) {
        this.storages = storages;
    }

    /** Ends the JVM with the exit code of the job, which says what Airflow has to do next. */
    public static void main(String[] args) {
        System.exit(commandLine(System.getenv()).execute(args));
    }

    /** The command line, with the storage that fits the URIs of the work list. */
    static CommandLine commandLine(Map<String, String> environment) {
        return new CommandLine(new Main(scheme -> "file".equals(scheme) ? Storage.local() : Storage.s3(environment)))
                .setExecutionExceptionHandler((problem, command, parsed) -> {
                    LOG.error("{} failed", command.getCommandName(), problem);
                    return CommandLine.ExitCode.SOFTWARE;
                });
    }

    /** What every job gets from Airflow. */
    static final class JobOptions {

        @Option(names = "--run-id", required = true, description = "dag/run/task/try, for the logs")
        private String runId;

        @Option(names = "--as-of", description = "Accepted because every job gets it; not needed here")
        private String asOf;

        @Option(names = "--params", required = true, description = "{\"work\": uri, \"out\": uri}")
        private String params;
    }

    /** What the job finds out about one file. */
    @FunctionalInterface
    private interface Inspection {
        /** Adds its findings to the entry and returns the key under which the file is counted. */
        String inspect(Storage storage, URI uri, ObjectNode entry) throws IOException;
    }

    /** Reads only the start of each file, so that this takes seconds for hundreds of them. */
    @Command(name = "classify", description = "Finds out what each file is.")
    int classify(@CommandLine.Mixin JobOptions options) throws IOException, InterruptedException {
        return run("classify", options, (storage, uri, entry) -> {
            byte[] head;
            try (InputStream file = storage.open(uri)) {
                head = file.readNBytes(Classifier.HEAD_BYTES);
            }
            Classification found = Classifier.classify(head);
            entry.put("domain", found.format().domain());
            entry.put("format", found.format().toString());
            entry.put("schema_version", found.schemaVersion());
            return found.format().domain();
        });
    }

    /** Reads each file from start to end, but keeps nothing of it. */
    @Command(name = "validate", description = "Checks that each file is complete and keeps its contract.")
    int validate(@CommandLine.Mixin JobOptions options) throws IOException, InterruptedException {
        // Created once, because compiling the XML schema takes longer than checking a file.
        Map<Storage, Validator> validators = new ConcurrentHashMap<>();
        return run("validate", options, (storage, uri, entry) -> {
            Validator.Counts counts = validators
                    .computeIfAbsent(storage, Validator::new)
                    .validate(
                            uri,
                            Format.of(entry.get("format").asText()),
                            entry.get("schema_version").asText());
            entry.put("records", counts.records());
            entry.put("rejects", counts.rejects());
            return "valid";
        });
    }

    private int run(String job, JobOptions options, Inspection inspection) throws IOException, InterruptedException {
        long started = System.nanoTime();
        JsonNode params = JSON.readTree(options.params);
        URI work = URI.create(params.required("work").asText());
        URI out = URI.create(params.required("out").asText());
        // On every line until the program ends. A log collector can put the lines of one run together by that.
        MDC.put("run", options.runId);
        MDC.put("job", job);
        LOG.info("{} for {}, with {}", job, options.runId, params);
        try (Storage storage = storages.apply(work.getScheme())) {
            JsonNode workList;
            try (InputStream list = storage.open(work)) {
                workList = JSON.readTree(list);
            }
            ArrayNode files = (ArrayNode) workList.required("files");
            Map<String, Integer> counts = inspectAll(storage, files, inspection);
            storage.write(out, JSON.writeValueAsBytes(workList));

            int rejected = counts.getOrDefault("rejected", 0);
            ObjectNode result = JSON.createObjectNode()
                    .put("status", files.isEmpty() ? "NO_DATA" : "OK")
                    .put("job", job)
                    .put("rows_in", files.size())
                    .put("rows_out", files.size() - rejected)
                    .put("rows_rejected", rejected)
                    .put("out", out.toString())
                    .put("duration_ms", (System.nanoTime() - started) / 1_000_000);
            result.set("counts", JSON.valueToTree(counts));
            LOG.info("{} files after {} ms: {}", files.size(), result.get("duration_ms"), counts);
            spec.commandLine().getOut().println(result);
            return files.isEmpty() ? NO_NEW_DATA : CommandLine.ExitCode.OK;
        }
    }

    /** Several files at a time, because most of the work is waiting for the storage. */
    private static Map<String, Integer> inspectAll(Storage storage, ArrayNode files, Inspection inspection)
            throws IOException, InterruptedException {
        List<Future<String>> outcomes = new ArrayList<>();
        Map<String, String> run = MDC.getCopyOfContextMap();
        try (ExecutorService threads = Executors.newFixedThreadPool(THREADS)) {
            for (JsonNode file : files) {
                outcomes.add(threads.submit(() -> {
                    // What is on every line belongs to a thread, and these are new ones.
                    MDC.setContextMap(run);
                    return inspect(storage, (ObjectNode) file, inspection);
                }));
            }
        }
        Map<String, Integer> counts = new TreeMap<>();
        for (Future<String> outcome : outcomes) {
            try {
                counts.merge(outcome.get(), 1, Integer::sum);
            } catch (ExecutionException problem) {
                // Not the file's fault, for example storage that is down. Nothing is decided and all is retried.
                throw new IOException(problem.getCause());
            }
        }
        return counts;
    }

    /** One file. A broken one is an answer too: its entry gets a reason, and the others go on. */
    private static String inspect(Storage storage, ObjectNode file, Inspection inspection) throws IOException {
        URI uri = URI.create(file.required("uri").asText());
        try {
            String outcome = inspection.inspect(storage, uri, file);
            LOG.debug("{}: {}", uri, outcome);
            return outcome;
        } catch (ContractViolation violation) {
            LOG.warn("{}: {}", uri, violation.toString());
            file.put("reason", violation.code().name());
            file.put("detail", violation.getMessage());
            return "rejected";
        }
    }
}
