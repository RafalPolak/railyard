package io.railyard.domain;

import java.time.DateTimeException;
import java.time.LocalDate;
import java.util.regex.Pattern;

/**
 * One run of one train. Train numbers are reused every day, so the number alone identifies nothing: the key is the
 * number plus the local date on which the train leaves its origin, e.g. {@code 60100/2026-03-28}.
 */
public record TrainUid(String trainNumber, LocalDate originDepartureDate) {

    private static final Pattern TRAIN_NUMBER = Pattern.compile("[0-9]{4,8}");

    public TrainUid {
        if (!TRAIN_NUMBER.matcher(trainNumber).matches()) {
            throw new IllegalArgumentException("a train number has 4 to 8 digits: '" + trainNumber + "'");
        }
    }

    /** Reads what {@link #toString()} writes. */
    public static TrainUid parse(String text) {
        int slash = text.indexOf('/');
        if (slash < 0) {
            throw new IllegalArgumentException("a train uid looks like 60100/2026-03-28: '" + text + "'");
        }
        try {
            return new TrainUid(text.substring(0, slash), LocalDate.parse(text.substring(slash + 1)));
        } catch (DateTimeException badDate) {
            throw new IllegalArgumentException("a train uid ends with an ISO date: '" + text + "'", badDate);
        }
    }

    /** The same for data from outside, where a mistake is a value and not an exception. */
    public static Validation<DataError, TrainUid> validate(String text) {
        return DataError.check(DataError.Reason.INVALID_TRAIN_UID, () -> parse(text));
    }

    @Override
    public String toString() {
        return trainNumber + "/" + originDepartureDate;
    }
}
