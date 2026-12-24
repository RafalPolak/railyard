package io.railyard.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

class ValidationTest {

    private final Validation<String, Integer> two = Validation.valid(2);
    private final Validation<String, Integer> bad = Validation.invalid("not a number");
    private final Validation<String, Integer> worse = Validation.invalid("not even text");

    @Test
    void mapTouchesOnlyValues() {
        assertThat(two.map(n -> n * 10)).isEqualTo(Validation.valid(20));
        assertThat(bad.map(n -> n * 10)).isEqualTo(bad);
    }

    @Test
    void combineKeepsTheErrorsOfBothSides() {
        assertThat(two.combine(two, Integer::sum)).isEqualTo(Validation.valid(4));
        assertThat(two.combine(bad, Integer::sum).errors()).containsExactly("not a number");
        assertThat(bad.combine(two, Integer::sum).errors()).containsExactly("not a number");
        assertThat(bad.combine(worse, Integer::sum).errors()).containsExactly("not a number", "not even text");
    }

    @Test
    void validHasNoErrorsAndInvalidHasSome() {
        assertThat(two.errors()).isEmpty();
        assertThatThrownBy(() -> new Validation.Invalid<String, Integer>(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aRecordReportsEveryBadFieldAtOnce() {
        var result = WagonNumber.validate("21 81 2471 217-4")
                .combine(LocationCode.validate("nowhere"), (wagon, location) -> wagon + "@" + location);
        assertThat(result.errors())
                .extracting(DataError::reason)
                .containsExactly(DataError.Reason.INVALID_WAGON_NUMBER, DataError.Reason.INVALID_LOCATION_CODE);
    }
}
