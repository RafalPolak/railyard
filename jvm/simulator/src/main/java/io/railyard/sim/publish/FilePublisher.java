package io.railyard.sim.publish;

import io.railyard.sim.feed.FeedItem;
import java.io.IOException;
import java.util.HashSet;
import java.util.Set;

/** Uploads files the way the producer promised, so that a reader never mistakes a partial file for a complete one. */
final class FilePublisher implements Publisher {

    private final RemoteFiles remote;
    private final Set<String> knownDirectories = new HashSet<>();

    FilePublisher(RemoteFiles remote) {
        this.remote = remote;
    }

    @Override
    public void publish(FeedItem item) throws IOException {
        FeedItem.RemoteFile file = (FeedItem.RemoteFile) item;
        String directory = file.path().substring(0, file.path().lastIndexOf('/'));
        if (knownDirectories.add(directory)) {
            remote.ensureDirectory(directory);
        }
        switch (file.handover()) {
            case PLAIN -> remote.write(file.path(), file.content());
            case MARKER -> {
                remote.write(file.path(), file.content());
                remote.write(file.path() + ".done", new byte[0]);
            }
            case RENAME -> {
                remote.write(file.path() + ".part", file.content());
                remote.rename(file.path() + ".part", file.path());
            }
        }
    }

    @Override
    public void close() throws IOException {
        remote.close();
    }
}
