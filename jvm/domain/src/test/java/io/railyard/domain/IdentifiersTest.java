package io.railyard.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.LocalDate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class IdentifiersTest {

    @Test
    void locationCodeRoundTrips() {
        assertThat(LocationCode.parse("XA10010")).isEqualTo(new LocationCode("XA", "10010"));
        assertThat(new LocationCode("XA", "10010")).hasToString("XA10010");
        assertThat(LocationCode.validate("XA10010")).isEqualTo(Validation.valid(LocationCode.parse("XA10010")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "X", "XA", "xa10010", "XA1001", "XA100100", "XA1001O"})
    void otherLocationCodesAreRejected(String text) {
        assertThat(LocationCode.validate(text).errors())
                .extracting(DataError::reason)
                .containsExactly(DataError.Reason.INVALID_LOCATION_CODE);
    }

    @Test
    void theSameNumberOnAnotherDayIsAnotherTrain() {
        TrainUid friday = TrainUid.parse("60100/2026-03-27");
        assertThat(friday).isEqualTo(new TrainUid("60100", LocalDate.of(2026, 3, 27)));
        assertThat(TrainUid.validate("60100/2026-03-27")).isEqualTo(Validation.valid(friday));
        assertThat(friday).hasToString("60100/2026-03-27").isNotEqualTo(TrainUid.parse("60100/2026-03-28"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "60100", "60100/", "60100/2026-02-30", "601/2026-03-27", "6010A/2026-03-27"})
    void otherTrainUidsAreRejected(String text) {
        assertThat(TrainUid.validate(text).errors())
                .extracting(DataError::reason)
                .containsExactly(DataError.Reason.INVALID_TRAIN_UID);
    }

    @ParameterizedTest
    @CsvSource({
        "12, OPERATIONS",
        "21, INFRASTRUCTURE",
        "31, INFRASTRUCTURE",
        "51, ROLLING_STOCK",
        "61, ROLLING_STOCK",
        "82, EXTERNAL",
        "91, SECONDARY"
    })
    void theFirstDigitOfADelayCauseIsItsGroup(String code, DelayCause.Group group) {
        assertThat(new DelayCause(code).group()).isEqualTo(group);
        assertThat(new DelayCause(code)).hasToString(code);
        assertThat(DelayCause.validate(code)).isEqualTo(Validation.valid(new DelayCause(code)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "1", "123", "01", "42", "7x"})
    void otherDelayCausesAreRejected(String text) {
        assertThatThrownBy(() -> new DelayCause(text)).hasMessageContaining("not a delay cause");
        assertThat(DelayCause.validate(text).errors()).hasSize(1);
    }
}
