package io.railyard.parsers;

import java.time.Instant;
import java.time.LocalDateTime;

/** A time as a partner writes it. Without an offset it means nothing until the location's time zone is known. */
public sealed interface EventTime {

    record Exact(Instant instant) implements EventTime {}

    record Local(LocalDateTime clock) implements EventTime {}
}
