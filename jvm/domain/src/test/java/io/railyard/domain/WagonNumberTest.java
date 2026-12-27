package io.railyard.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class WagonNumberTest {

    @ParameterizedTest
    @ValueSource(strings = {"21 81 2471 217-3", "218124712173", "21-81-2471-217-3"})
    void everySpellingIsTheSameWagon(String text) {
        assertThat(WagonNumber.parse(text)).isEqualTo(new WagonNumber("218124712173"));
        assertThat(WagonNumber.parse(text)).hasToString("21 81 2471 217-3");
        assertThat(WagonNumber.validate(text)).isEqualTo(Validation.valid(WagonNumber.parse(text)));
    }

    @Test
    void wrongCheckDigitIsRejected() {
        assertThatThrownBy(() -> WagonNumber.parse("21 81 2471 217-4"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expected 3");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "21812471217", "2181247121733", "21812471217X", "٢١٨١٢٤٧١٢١٧٣"})
    void anythingButTwelveAsciiDigitsIsRejected(String text) {
        assertThatThrownBy(() -> WagonNumber.parse(text)).hasMessageContaining("12 digits");
    }

    @Property
    void computedCheckDigitAlwaysValidates(@ForAll("first11") String first11) {
        String number = first11 + WagonNumber.checkDigit(first11);
        assertThat(new WagonNumber(number).digits()).isEqualTo(number);
    }

    @Property
    void everySingleDigitErrorIsDetected(
            @ForAll("first11") String first11,
            @ForAll @IntRange(max = 11) int position,
            @ForAll @IntRange(min = 1, max = 9) int shift) {
        StringBuilder misread = new StringBuilder(first11 + WagonNumber.checkDigit(first11));
        int digit = misread.charAt(position) - '0';
        misread.setCharAt(position, (char) ('0' + (digit + shift) % 10));
        assertThatThrownBy(() -> new WagonNumber(misread.toString())).hasMessageContaining("check digit");
    }

    @Provide
    Arbitrary<String> first11() {
        return Arbitraries.strings().numeric().ofLength(11);
    }
}
