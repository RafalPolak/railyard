package io.railyard.sim.publish;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;

/** Decides when an item may go out. */
@FunctionalInterface
public interface Pacer {

    /** Everything at once: for tests and for loading a scenario. */
    Pacer IMMEDIATE = due -> {};

    /** Returns when the simulated time {@code due} has come. */
    void await(Instant due) throws InterruptedException;

    /** Follows the clock from now on. With speed 60 a simulated hour takes a minute. Overdue items go out at once. */
    static Pacer realTime(InstantSource clock, double speed) {
        Instant started = clock.instant();
        return due -> {
            long simulated = Duration.between(started, due).toMillis();
            long passed = Duration.between(started, clock.instant()).toMillis();
            long wait = (long) (simulated / speed) - passed;
            if (wait > 0) {
                Thread.sleep(wait);
            }
        };
    }
}
