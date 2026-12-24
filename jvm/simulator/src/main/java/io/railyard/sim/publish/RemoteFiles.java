package io.railyard.sim.publish;

import java.io.Closeable;
import java.io.IOException;

/** The few operations that file servers have in common. Paths are relative to the login directory. */
interface RemoteFiles extends Closeable {

    /** Creates the directory if it is not there yet. */
    void ensureDirectory(String path) throws IOException;

    /** Creates or replaces a file. */
    void write(String path, byte[] content) throws IOException;

    /** Replaces the target if it exists. */
    void rename(String from, String to) throws IOException;
}
