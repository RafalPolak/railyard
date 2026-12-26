package io.railyard.sim.feed;

import io.railyard.sim.model.Rng;
import io.railyard.sim.model.Scenario;
import io.railyard.sim.model.World;
import java.nio.charset.Charset;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** One world and what the partners say about it, with and without faults. Built once per test run. */
public final class Samples {

    static final LocalDate START = LocalDate.of(2026, 3, 27);
    static final World WORLD = World.simulate(Scenario.load("dst_weekend"), START, 3, 42);
    public static final Dispatch CLEAN = dispatch("dst_weekend", "none");
    static final Dispatch HARSH = dispatch("dst_weekend", "harsh");

    private Samples() {}

    static Dispatch dispatch(String scenario, String faults) {
        return Dispatch.prepare(new DispatchRequest(scenario, START, 3, 42, faults, null));
    }

    static List<FeedItem.RemoteFile> files(Dispatch dispatch, String pathPrefix) {
        return dispatch.items().stream()
                .filter(FeedItem.RemoteFile.class::isInstance)
                .map(FeedItem.RemoteFile.class::cast)
                .filter(file -> file.path().startsWith(pathPrefix))
                .toList();
    }

    static List<FeedItem.Message> messages(Dispatch dispatch) {
        return dispatch.items().stream()
                .filter(FeedItem.Message.class::isInstance)
                .map(FeedItem.Message.class::cast)
                .toList();
    }

    /** The cells of a CSV without its header. */
    static List<List<String>> rows(byte[] csv, Charset charset, String delimiter, String lineEnd) {
        List<List<String>> rows = new ArrayList<>();
        for (String line : new String(csv, charset).split(lineEnd)) {
            rows.add(List.of(line.split(Pattern.quote(delimiter), -1)));
        }
        return rows.subList(1, rows.size());
    }

    static List<List<String>> truth(Dispatch dispatch, String name) {
        return rows(dispatch.truth().get(name), java.nio.charset.StandardCharsets.UTF_8, ",", "\n");
    }

    /** Everything about an item, short enough to compare thousands of them. */
    static List<String> fingerprints(List<FeedItem> items) {
        return items.stream()
                .map(item -> switch (item) {
                    case FeedItem.RemoteFile file ->
                        file.target() + " " + file.path() + " " + file.handover() + " " + file.availableAt() + " "
                                + sha256(file.content());
                    case FeedItem.Message message ->
                        message.topic() + " " + message.key() + " v" + message.schemaVersion() + " "
                                + message.availableAt() + " " + sha256(message.value());
                    case FeedItem.RowChange change -> change.toString();
                    case FeedItem.WeatherAnswer answer -> answer.availableAt() + " " + sha256(answer.mapping());
                })
                .toList();
    }

    static Map<String, String> truthFingerprints(Dispatch dispatch) {
        Map<String, String> sums = new java.util.TreeMap<>();
        dispatch.truth().forEach((name, content) -> sums.put(name, sha256(content)));
        return sums;
    }

    private static String sha256(byte[] content) {
        return HexFormat.of().formatHex(Rng.sha256(content));
    }
}
