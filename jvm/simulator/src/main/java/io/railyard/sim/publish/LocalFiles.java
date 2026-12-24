package io.railyard.sim.publish;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/** A directory instead of a server. */
record LocalFiles(Path root) implements RemoteFiles {

    @Override
    public void ensureDirectory(String path) throws IOException {
        Files.createDirectories(root.resolve(path));
    }

    @Override
    public void write(String path, byte[] content) throws IOException {
        Files.write(root.resolve(path), content);
    }

    @Override
    public void rename(String from, String to) throws IOException {
        Files.move(root.resolve(from), root.resolve(to), StandardCopyOption.REPLACE_EXISTING);
    }

    @Override
    public void close() {
        // Nothing is open
    }
}
