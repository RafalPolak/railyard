package io.railyard.domain;

import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Either a value or <em>all</em> the reasons why there is none.
 *
 * <p>Bad data is an expected outcome, not an exception: one wrong wagon must not stop a train, and a partner wants to
 * hear about every mistake in a record at once.
 */
public sealed interface Validation<E, T> {

    /** There is a value. */
    record Valid<E, T>(T value) implements Validation<E, T> {}

    /** There is none, and at least one reason. */
    record Invalid<E, T>(List<E> errors) implements Validation<E, T> {
        public Invalid {
            if (errors.isEmpty()) {
                throw new IllegalArgumentException("an invalid result needs at least one error");
            }
            errors = List.copyOf(errors);
        }
    }

    /** Wraps a value. */
    static <E, T> Validation<E, T> valid(T value) {
        return new Valid<>(value);
    }

    /** Wraps the only thing that is wrong. */
    static <E, T> Validation<E, T> invalid(E error) {
        return new Invalid<>(List.of(error));
    }

    /** All reasons, or an empty list if there is a value. */
    default List<E> errors() {
        return switch (this) {
            case Valid<E, T> valid -> List.of();
            case Invalid<E, T> invalid -> invalid.errors;
        };
    }

    /** Changes the value if there is one. Errors stay as they are. */
    default <U> Validation<E, U> map(Function<? super T, ? extends U> function) {
        return switch (this) {
            case Valid<E, T> valid -> valid(function.apply(valid.value));
            case Invalid<E, T> invalid -> new Invalid<>(invalid.errors);
        };
    }

    /** Joins two independent results. If either is invalid, the errors of both survive. */
    default <U, R> Validation<E, R> combine(
            Validation<E, U> other, BiFunction<? super T, ? super U, ? extends R> function) {
        if (this instanceof Valid<E, T> left && other instanceof Valid<E, U> right) {
            return valid(function.apply(left.value, right.value));
        }
        List<E> errors = new ArrayList<>(errors());
        errors.addAll(other.errors());
        return new Invalid<>(errors);
    }
}
