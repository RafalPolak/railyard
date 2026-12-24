package io.railyard.sim;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.railyard.sim.feed.DispatchRequest;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Accepts scenarios over HTTP and works on them one after the other.
 *
 * <ul>
 *   <li>{@code POST /runs}: a {@link DispatchRequest} plus a {@code request_id}. Answers 202.
 *   <li>{@code GET /runs/<request_id>}: how it is going.
 *   <li>{@code GET /healthz}
 * </ul>
 *
 * <p>The caller chooses the request id, which makes the POST idempotent: after a timeout the caller just repeats it and
 * nothing runs twice. Only a failed run starts again.
 */
final class AdminApi implements AutoCloseable {

    /** Does the work and returns a summary of it. */
    interface Dispatcher {
        Map<String, Object> dispatch(DispatchRequest request) throws IOException, InterruptedException;
    }

    enum Status {
        QUEUED,
        RUNNING,
        SUCCEEDED,
        FAILED
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record Run(
            @JsonProperty("run_id") String runId,
            Status status,
            DispatchRequest request,
            Map<String, Object> summary,
            String error) {

        private Run now(Status newStatus, Map<String, Object> newSummary, String newError) {
            return new Run(runId, newStatus, request, newSummary, newError);
        }
    }

    private record Answer(int code, Object body) {}

    private static final Logger LOG = LoggerFactory.getLogger(AdminApi.class);
    private static final ObjectMapper JSON = JsonMapper.builder()
            .addModule(new JavaTimeModule())
            .enable(MapperFeature.ACCEPT_CASE_INSENSITIVE_ENUMS)
            .enable(SerializationFeature.WRITE_ENUMS_USING_TO_STRING)
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .build();
    private static final String RUNS = "/runs";

    private final HttpServer server;
    private final Dispatcher dispatcher;
    private final Map<String, Run> runs = new ConcurrentHashMap<>();
    private final ExecutorService worker = Executors.newSingleThreadExecutor();

    private AdminApi(HttpServer server, Dispatcher dispatcher) {
        this.server = server;
        this.dispatcher = dispatcher;
    }

    static AdminApi start(int port, Dispatcher dispatcher) throws IOException {
        AdminApi api = new AdminApi(HttpServer.create(new InetSocketAddress(port), 0), dispatcher);
        api.server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        api.server.createContext("/", api::handle);
        api.server.start();
        return api;
    }

    int port() {
        return server.getAddress().getPort();
    }

    @Override
    public void close() {
        server.stop(0);
        worker.shutdownNow();
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            Answer answer;
            try {
                answer = route(exchange);
            } catch (RuntimeException bug) {
                LOG.error("{} {} failed", exchange.getRequestMethod(), exchange.getRequestURI(), bug);
                answer = error(500, bug.toString());
            }
            byte[] body = JSON.writeValueAsBytes(answer.body);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(answer.code, body.length);
            exchange.getResponseBody().write(body);
        }
    }

    private Answer route(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        String call = exchange.getRequestMethod() + " " + path;
        if (call.equals("GET /healthz")) {
            return new Answer(200, Map.of("status", "UP"));
        }
        if (call.equals("POST " + RUNS)) {
            return submit(exchange.getRequestBody().readAllBytes());
        }
        if (call.startsWith("GET " + RUNS + "/")) {
            Run run = runs.get(path.substring(RUNS.length() + 1));
            return run == null ? error(404, "no such run") : new Answer(200, run);
        }
        return error(404, "nothing here");
    }

    private Answer submit(byte[] body) {
        String id;
        DispatchRequest request;
        try {
            JsonNode json = JSON.readTree(body);
            id = json.path("request_id").asText();
            if (!id.matches("[A-Za-z0-9_.-]{1,250}")) {
                return error(400, "request_id must be 1 to 250 of the characters A-Z a-z 0-9 _ . -");
            }
            request = JSON.treeToValue(((ObjectNode) json).without("request_id"), DispatchRequest.class);
        } catch (JsonProcessingException invalid) {
            Throwable cause = invalid.getCause();
            return error(400, cause == null ? invalid.getOriginalMessage() : cause.getMessage());
        } catch (IOException impossible) {
            throw new IllegalStateException("the body is already in memory", impossible);
        }
        Run fresh = new Run(id, Status.QUEUED, request, null, null);
        Run current = runs.merge(id, fresh, (known, retry) -> known.status == Status.FAILED ? retry : known);
        if (current == fresh) {
            worker.execute(() -> work(fresh));
        } else if (!current.request.equals(request)) {
            return error(409, "request_id was already used for a different request");
        }
        return new Answer(202, current);
    }

    private void work(Run run) {
        LOG.info("run {}: {}", run.runId, run.request);
        runs.put(run.runId, run.now(Status.RUNNING, null, null));
        try {
            Map<String, Object> summary = dispatcher.dispatch(run.request);
            runs.put(run.runId, run.now(Status.SUCCEEDED, summary, null));
        } catch (Exception problem) {
            LOG.error("run {} failed", run.runId, problem);
            runs.put(run.runId, run.now(Status.FAILED, null, problem.toString()));
        }
    }

    private static Answer error(int code, String message) {
        return new Answer(code, Map.of("error", message));
    }
}
