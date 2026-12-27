package io.railyard.parsers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.SequenceInputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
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

    /** One broken file must not take the memory of the job, or no file at all would be read any more. */
    @ParameterizedTest
    @EnumSource
    void aFileThatNeverEndsIsRefused(Format format) throws IOException {
        String start = switch (format) {
            case CIF -> new String(Read.sample("valid/cif.timetable-1.0.cif"), StandardCharsets.US_ASCII);
            case TAF_XML ->
                "<WagonMovementMessage xmlns='urn:railyard:taf:wagon-movement:1.0'><WagonMovement><EventType>";
            case PARTNER_B_CSV -> String.join(";", PartnerBMovements.PARSER.columns()) + "\r\n";
            case DELAY_CSV -> String.join(",", DelayReport.PARSER.columns()) + "\n";
        };
        if (format == Format.CIF) {
            start = start.substring(0, start.indexOf('\n') + 1);
        }
        InputStream endless = new SequenceInputStream(
                new ByteArrayInputStream(start.getBytes(StandardCharsets.UTF_8)), new Endless());
        assertThatThrownBy(() -> format.parser().parse(endless).forEach(record -> {}))
                .isInstanceOfSatisfying(
                        ContractViolation.class,
                        refused -> assertThat(refused.code()).isEqualTo(ContractViolation.Code.MALFORMED));
    }

    /** The letter A, again and again. */
    private static final class Endless extends InputStream {

        @Override
        public int read() {
            return 'A';
        }

        @Override
        public int read(byte[] buffer, int from, int length) {
            Arrays.fill(buffer, from, from + length, (byte) 'A');
            return length;
        }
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
