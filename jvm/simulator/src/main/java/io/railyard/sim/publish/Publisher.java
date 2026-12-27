package io.railyard.sim.publish;

import io.railyard.sim.feed.FeedItem;
import java.io.IOException;

/** Sends feed items to one remote system, in order. Used by one thread at a time. */
public interface Publisher extends AutoCloseable {

    /** Sends one item. It may still be on its way when this returns. */
    void publish(FeedItem item) throws IOException;

    /** Returns only when everything has really been handed over. */
    @Override
    void close() throws IOException;
}
