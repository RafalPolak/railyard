package io.railyard.sim.feed;

import java.time.Instant;
import java.util.Map;
import java.util.SortedMap;

/** One thing a partner publishes, and when. */
public sealed interface FeedItem {

    Target target();

    Instant availableAt();

    /** How the producer shows that a file is complete. FTP has no transactions, so this is an agreement. */
    enum Handover {
        /** Just upload it. The reader has to wait until the size stops changing. */
        PLAIN,
        /** Upload {@code X}, then an empty {@code X.done}. */
        MARKER,
        /** Upload {@code X.part}, then rename it to {@code X}. */
        RENAME
    }

    /** @param path relative to the login directory of the account */
    record RemoteFile(Target target, String path, byte[] content, Handover handover, Instant availableAt)
            implements FeedItem {

        RemoteFile with(String newPath, byte[] newContent, Instant newAvailableAt) {
            return new RemoteFile(target, newPath, newContent, handover, newAvailableAt);
        }
    }

    /**
     * A write to the legacy database.
     *
     * @param table without its schema; one of {@code wagon}, {@code wagon_keeper}, {@code maintenance_status}, {@code consignment}
     * @param values the row by column name, or only {@code wagon_no} for a deletion. The database itself adds
     *     {@code updated_at}
     */
    record RowChange(String table, boolean deletion, SortedMap<String, String> values, Instant availableAt)
            implements FeedItem {

        @Override
        public Target target() {
            return Target.TMS;
        }
    }

    /**
     * How the weather service answers questions about one place in bad weather.
     *
     * @param mapping a stub mapping of WireMock, as JSON
     */
    record WeatherAnswer(byte[] mapping, Instant availableAt) implements FeedItem {

        /** Marks what comes from a scenario, so that it can be removed again. */
        public static final Map<String, String> METADATA = Map.of("source", "railyard-sim");

        @Override
        public Target target() {
            return Target.WEATHER;
        }
    }

    record Message(String topic, String key, int schemaVersion, byte[] value, Instant availableAt) implements FeedItem {

        @Override
        public Target target() {
            return Target.KAFKA;
        }
    }
}
