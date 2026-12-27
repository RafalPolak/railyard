package io.railyard.domain;

import java.util.function.Supplier;

/**
 * Something wrong with a piece of partner data. The reason is a code, so rejects can be counted and routed; the detail
 * is for people.
 */
public record DataError(Reason reason, String detail) {

    /** What kind of mistake. Becomes the {@code reason_code} in the tables of rejects. */
    public enum Reason {
        INVALID_WAGON_NUMBER,
        INVALID_LOCATION_CODE,
        INVALID_TRAIN_UID,
        INVALID_DELAY_CAUSE,
        /** A field that cannot be read at all: an unknown code, a date that does not exist, a missing value. */
        INVALID_FIELD
    }

    /** Runs a parser that throws on bad input and turns that exception into a value. */
    public static <T> Validation<DataError, T> check(Reason reason, Supplier<T> parser) {
        try {
            return Validation.valid(parser.get());
        } catch (IllegalArgumentException invalid) {
            return Validation.invalid(new DataError(reason, invalid.getMessage()));
        }
    }
}
