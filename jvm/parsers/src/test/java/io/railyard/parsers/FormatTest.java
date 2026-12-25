package io.railyard.parsers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class FormatTest {

    @Test
    void everyFormatHasATrack() {
        assertThat(Arrays.stream(Format.values()).map(Format::domain))
                .containsExactly("timetables", "wagon_events", "wagon_events", "delay_reports");
    }

    @ParameterizedTest
    @EnumSource
    void namesRoundTrip(Format format) {
        assertThat(Format.of(format.toString())).isEqualTo(format);
        assertThat(format.toString()).isLowerCase();
    }

    /** A connection that breaks is not a broken file: it must not end in quarantine. */
    @ParameterizedTest
    @EnumSource(names = {"CIF", "PARTNER_B_CSV", "DELAY_CSV"})
    void unreadableInputIsNotAContractViolation(Format format) {
        InputStream broken = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("connection reset");
            }
        };
        assertThatThrownBy(() -> format.parser().parse(broken)).isInstanceOf(UncheckedIOException.class);
    }
}
