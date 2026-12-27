package io.railyard.parsers;

import java.time.Instant;
import java.time.LocalDateTime;

/** A time as a partner writes it. Without an offset it means nothing until the location's time zone is known. */
public sealed interface EventTime {

    /** With an offset: one point in time, wherever it is read. */
    record Exact(Instant instant) implements EventTime {}

    /** What the clock on the wall has shown. In the hour that is repeated in autumn it means two times. */
    record Local(LocalDateTime clock) implements EventTime {}
}
