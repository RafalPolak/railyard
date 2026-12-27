package io.railyard.parsers;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.Optional;

/**
 * One schedule of a timetable file, together with what the file says about itself.
 *
 * @param days Monday to Sunday, {@code 1} = runs
 * @param trainNumber as printed
 * @param ru who runs the train; absent when the record only cancels or deletes
 * @param stops empty when the record only cancels or deletes
 */
public record TimetableRecord(
        Header header,
        Transaction transaction,
        String uid,
        LocalDate from,
        LocalDate to,
        String days,
        String trainNumber,
        Stp stp,
        Optional<String> ru,
        List<Stop> stops) {

    /**
     * @param extractedAt local time of the infrastructure manager; orders the files, whenever they arrive
     * @param full replaces everything known before; otherwise the file only holds changes
     */
    public record Header(LocalDateTime extractedAt, String reference, boolean full) {}

    /** What the file wants to be done with the schedule. */
    public enum Transaction {
        NEW,
        REVISE,
        DELETE
    }

    /** Short-term planning. For one train and day a later constant wins over an earlier one, except NEW and OVERLAY. */
    public enum Stp {
        PERMANENT,
        NEW,
        OVERLAY,
        CANCELLED
    }

    /**
     * Clock times at the stop, to half a minute. They carry no date: whether midnight has passed can only be told with
     * the time zones of the stops, because a train that crosses a border can also arrive before it left.
     */
    public record Stop(
            String tiploc, Optional<LocalTime> arrival, Optional<LocalTime> departure, Optional<LocalTime> pass) {}
}
