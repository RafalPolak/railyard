package io.railyard.sim;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.railyard.sim.feed.DispatchRequest;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class AdminApiTest {

    private static final String ORDER = """
            {"request_id": "%s", "scenario": "storm", "start_date": "2026-03-27", "days": 1, "seed": %d,
             "targets": ["ftp_a", "kafka"]}""";

    private record Reply(int code, JsonNode body) {}

    private final HttpClient http = HttpClient.newHttpClient();
    private final List<DispatchRequest> dispatched = Collections.synchronizedList(new ArrayList<>());
    private final CountDownLatch mayFinish = new CountDownLatch(1);
    private volatile IOException problem;
    private AdminApi api;

    @BeforeEach
    void start() throws IOException {
        api = AdminApi.start(0, request -> {
            dispatched.add(request);
            assertThat(mayFinish.await(10, TimeUnit.SECONDS)).isTrue();
            if (problem != null) {
                throw problem;
            }
            return Map.of("days", request.days());
        });
    }

    @AfterEach
    void stop() {
        api.close();
    }

    private Reply call(String method, String path, String body) throws IOException, InterruptedException {
        HttpResponse<String> response = http.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + path))
                        .method(method, HttpRequest.BodyPublishers.ofString(body))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        return new Reply(response.statusCode(), new ObjectMapper().readTree(response.body()));
    }

    private JsonNode await(String id, String status) throws IOException, InterruptedException {
        for (int i = 0; i < 500; i++) {
            JsonNode run = call("GET", "/runs/" + id, "").body;
            if (run.get("status").asText().equals(status)) {
                return run;
            }
            Thread.sleep(10);
        }
        throw new AssertionError(id + " never became " + status);
    }

    @Test
    void aRunGoesFromQueuedToSucceeded() throws Exception {
        Reply accepted = call("POST", "/runs", ORDER.formatted("one", 1));
        assertThat(accepted.code).isEqualTo(202);
        assertThat(accepted.body.get("run_id").asText()).isEqualTo("one");
        assertThat(accepted.body.get("request")).hasToString("""
                {"scenario":"storm","start_date":"2026-03-27","days":1,"seed":1,\
                "fault_profile":"mild","targets":["ftp_a","kafka"],"volume":1}""");
        await("one", "RUNNING");
        assertThat(call("POST", "/runs", ORDER.formatted("two", 1))
                        .body
                        .get("status")
                        .asText())
                .isEqualTo("QUEUED");
        assertThat(call("GET", "/runs/two", "").body.get("status").asText()).isEqualTo("QUEUED");
        mayFinish.countDown();
        assertThat(await("one", "SUCCEEDED").get("summary")).hasToString("{\"days\":1}");
        await("two", "SUCCEEDED");
    }

    @Test
    void repeatingARequestDoesNotRepeatTheWork() throws Exception {
        mayFinish.countDown();
        call("POST", "/runs", ORDER.formatted("one", 1));
        await("one", "SUCCEEDED");
        Reply again = call("POST", "/runs", ORDER.formatted("one", 1));
        assertThat(again.code).isEqualTo(202);
        assertThat(again.body.get("status").asText()).isEqualTo("SUCCEEDED");
        assertThat(dispatched).hasSize(1);
        assertThat(call("POST", "/runs", ORDER.formatted("one", 2)).code).isEqualTo(409);
    }

    @Test
    void onlyAFailedRunStartsAgain() throws Exception {
        problem = new IOException("sftp is down");
        mayFinish.countDown();
        call("POST", "/runs", ORDER.formatted("one", 1));
        assertThat(await("one", "FAILED").get("error").asText()).contains("sftp is down");
        problem = null;
        call("POST", "/runs", ORDER.formatted("one", 1));
        await("one", "SUCCEEDED");
        assertThat(dispatched).hasSize(2);
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            quoteCharacter = '`',
            value = {
                "not json | Unrecognized token",
                "`` | request_id must be",
                "[] | request_id must be",
                "{\"request_id\": \"a/b\"} | request_id must be",
                "{\"request_id\": \"a\", \"scenario\": \"x\"} | start_date is missing",
                "{\"request_id\": \"a\"} | scenario must be one of",
                "{\"request_id\": \"a\", \"scenario\": \"storm\", \"start_date\": \"2026-03-27\", \"days\": 1, \"speed\": 5} | Unrecognized field",
                "{\"request_id\": \"a\", \"targets\": [\"moon\"]} | moon"
            })
    void badRequestsAreExplained(String body, String expected) throws Exception {
        Reply reply = call("POST", "/runs", body);
        assertThat(reply.code).isEqualTo(400);
        assertThat(reply.body.get("error").asText()).contains(expected);
        assertThat(dispatched).isEmpty();
    }

    @Test
    void oddInputGetsAnAnswerToo() throws Exception {
        assertThat(call("POST", "/runs", "{\"request_id\": {}}").code).isEqualTo(400);
        assertThat(call("GET", "/runs/%00", "").code).isEqualTo(404);
    }

    @Test
    void otherPaths() throws Exception {
        assertThat(call("GET", "/healthz", "").body).hasToString("{\"status\":\"UP\"}");
        assertThat(call("GET", "/runs/ghost", "").code).isEqualTo(404);
        assertThat(call("DELETE", "/runs/ghost", "").code).isEqualTo(404);
    }
}
