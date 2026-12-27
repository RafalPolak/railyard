package io.railyard.parsers;

import io.railyard.domain.DataError;
import io.railyard.domain.Validation;

/**
 * One record of a file, readable or not. The offset says where: a line number, or the position among the records of an
 * XML message, from 1. Together with the hash of the file it identifies a record forever.
 */
public sealed interface ParseResult<T> {

    /** Where in the file the record is, from 1. */
    long offset();

    /** The record could be read. Whether what it says is true is another question. */
    record Parsed<T>(long offset, T value) implements ParseResult<T> {}

    /** @param raw the record as it came, for whoever has to find out what went wrong */
    record Rejected<T>(long offset, DataError error, String raw) implements ParseResult<T> {}

    /** The first error is reported; the raw record shows the rest. */
    static <T> ParseResult<T> of(long offset, String raw, Validation<DataError, T> result) {
        return switch (result) {
            case Validation.Valid<DataError, T> valid -> new Parsed<>(offset, valid.value());
            case Validation.Invalid<DataError, T> invalid ->
                new Rejected<>(offset, invalid.errors().getFirst(), raw);
        };
    }
}
