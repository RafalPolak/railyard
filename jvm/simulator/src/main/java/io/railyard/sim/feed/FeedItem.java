package io.railyard.sim.feed;

import java.time.Instant;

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

    record Message(String topic, String key, int schemaVersion, byte[] value, Instant availableAt) implements FeedItem {

        @Override
        public Target target() {
            return Target.KAFKA;
        }
    }
}
