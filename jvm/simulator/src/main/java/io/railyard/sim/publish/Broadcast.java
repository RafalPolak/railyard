package io.railyard.sim.publish;

import io.railyard.sim.feed.Dispatch;
import io.railyard.sim.feed.FeedItem;
import io.railyard.sim.feed.Target;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Publishes a dispatch to all its targets at the same time. A slow or dead target does not hold up the others. */
public final class Broadcast {

    private static final Logger LOG = LoggerFactory.getLogger(Broadcast.class);

    private Broadcast() {}

    /**
     * Returns when everything is published.
     *
     * @throws IOException if any target failed; the others have been served completely
     */
    public static void send(Dispatch dispatch, Endpoints endpoints, Pacer pacer)
            throws IOException, InterruptedException {
        // First, so that a test never sees a feed without its truth.
        for (Map.Entry<String, byte[]> file : dispatch.truth().entrySet()) {
            endpoints.truth().put(dispatch.request().scenario() + "/" + file.getKey(), file.getValue());
        }
        List<Future<Void>> targets = new ArrayList<>();
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            for (Target target : dispatch.request().targets()) {
                targets.add(threads.submit(() -> {
                    serve(target, dispatch.items(), endpoints, pacer);
                    return null;
                }));
            }
        }
        IOException failed = new IOException("not every target was served");
        for (Future<Void> target : targets) {
            try {
                target.get();
            } catch (ExecutionException problem) {
                failed.addSuppressed(problem.getCause());
            }
        }
        if (failed.getSuppressed().length > 0) {
            List<String> reasons = new ArrayList<>();
            for (Throwable reason : failed.getSuppressed()) {
                reasons.add(reason.getMessage());
            }
            throw new IOException(String.join("; ", reasons), failed);
        }
    }

    private static void serve(Target target, List<FeedItem> items, Endpoints endpoints, Pacer pacer)
            throws IOException, InterruptedException {
        int sent = 0;
        try (Publisher publisher = endpoints.connect(target)) {
            for (FeedItem item : items) {
                if (item.target() == target) {
                    pacer.await(item.availableAt());
                    publisher.publish(item);
                    sent++;
                }
            }
        }
        LOG.info("{}: {} items published", target, sent);
    }
}
