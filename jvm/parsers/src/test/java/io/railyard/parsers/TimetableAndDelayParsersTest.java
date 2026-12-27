package io.railyard.parsers;

import static org.assertj.core.api.Assertions.assertThat;

import io.railyard.domain.DelayCause;
import io.railyard.domain.TrainUid;
import io.railyard.parsers.TimetableRecord.Stop;
import io.railyard.parsers.TimetableRecord.Stp;
import io.railyard.parsers.TimetableRecord.Transaction;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class TimetableAndDelayParsersTest {

    private final CifParser parser = new CifParser();
    /** HD, BS, BX, LO, LI, LT, BS (cancelled), ZZ */
    private List<String> lines;

    @BeforeEach
    void readSample() throws IOException {
        lines = new String(Read.sample("valid/cif.timetable-1.0.cif"), StandardCharsets.US_ASCII)
                .lines()
                .toList();
    }

    private static String join(List<String> lines) {
        return String.join("\n", lines) + "\n";
    }

    private String with(int line, String good, String bad) {
        assertThat(lines.get(line)).containsPattern(good);
        return join(lines).replace(lines.get(line), lines.get(line).replaceFirst(good, bad));
    }

    private void violates(String file, ContractViolation.Code code, String detail) {
        try {
            Read.all(parser, file);
        } catch (ContractViolation violation) {
            assertThat(violation.code()).isEqualTo(code);
            assertThat(violation).hasMessageContaining(detail);
            return;
        }
        throw new AssertionError("the file was accepted");
    }

    @Test
    void aScheduleHasItsStopsToHalfAMinute() {
        List<ParseResult<TimetableRecord>> results = Read.all(parser, join(lines));
        assertThat(results).hasSize(2);
        assertThat(results.getFirst())
                .isEqualTo(new ParseResult.Parsed<>(
                        2,
                        new TimetableRecord(
                                new TimetableRecord.Header(LocalDateTime.of(2026, 3, 26, 17, 0), "TT00001", true),
                                Transaction.NEW,
                                "R60100",
                                LocalDate.of(2026, 3, 27),
                                LocalDate.of(2026, 12, 11),
                                "1111111",
                                "60100",
                                Stp.PERMANENT,
                                Optional.of("RA"),
                                List.of(
                                        new Stop(
                                                "PRTHVN",
                                                Optional.empty(),
                                                Optional.of(LocalTime.of(23, 50)),
                                                Optional.empty()),
                                        new Stop(
                                                "ALDRJN",
                                                Optional.empty(),
                                                Optional.empty(),
                                                Optional.of(LocalTime.of(0, 28, 30))),
                                        new Stop(
                                                "NRTHGTY",
                                                Optional.of(LocalTime.of(0, 50, 30)),
                                                Optional.empty(),
                                                Optional.empty())))));
        assertThat(results.getLast()).isInstanceOfSatisfying(ParseResult.Parsed.class, parsed -> {
            TimetableRecord cancelled = (TimetableRecord) parsed.value();
            assertThat(parsed.offset()).isEqualTo(7);
            assertThat(cancelled.stp()).isEqualTo(Stp.CANCELLED);
            assertThat(cancelled.ru()).isEmpty();
            assertThat(cancelled.stops()).isEmpty();
        });
    }

    @Test
    void aStopWithAHaltHasTwoTimes() {
        // LI: arrival in columns 11-15, departure in 16-20
        String halt = with(4, "          0028H", "0028H0033      ");
        ParseResult<TimetableRecord> first = Read.all(parser, halt).getFirst();
        assertThat(first)
                .isInstanceOfSatisfying(
                        ParseResult.Parsed.class,
                        parsed -> assertThat(((TimetableRecord) parsed.value())
                                        .stops()
                                        .get(1))
                                .isEqualTo(new Stop(
                                        "ALDRJN",
                                        Optional.of(LocalTime.of(0, 28, 30)),
                                        Optional.of(LocalTime.of(0, 33)),
                                        Optional.empty())));
    }

    @ParameterizedTest
    @CsvSource({"BSNR, N, NEW", "BSRR, R, REVISE"})
    void transactions(String expectedStart, String code, Transaction transaction) {
        String file = with(1, "BSN", "BS" + code);
        assertThat(file).contains(expectedStart);
        assertThat(Read.all(parser, file).getFirst())
                .isInstanceOfSatisfying(
                        ParseResult.Parsed.class,
                        parsed -> assertThat(((TimetableRecord) parsed.value()).transaction())
                                .isEqualTo(transaction));
    }

    @ParameterizedTest
    @CsvSource({"P$, O, OVERLAY", "P$, N, NEW"})
    void shortTermPlanning(String good, String code, Stp stp) {
        String file = join(lines).replace(lines.get(1), lines.get(1).replaceFirst(good, code));
        assertThat(Read.all(parser, file).getFirst())
                .isInstanceOfSatisfying(
                        ParseResult.Parsed.class,
                        parsed -> assertThat(((TimetableRecord) parsed.value()).stp())
                                .isEqualTo(stp));
    }

    @Test
    void aDeletionNeedsNoStops() {
        String file = join(List.of(lines.get(0), lines.get(1).replace("BSN", "BSD"), lines.get(7)));
        assertThat(Read.all(parser, file)).singleElement().isInstanceOf(ParseResult.Parsed.class);
    }

    @ParameterizedTest
    @CsvSource({
        "1, BSN, BSX, unknown transaction X",
        "1, P$, Q, unknown STP indicator Q",
        "1, P$, C, stops that make no sense",
        "1, 260327, 260230, 260230",
        "1, 1111111, 1111112, days run",
        "3, '2350 ', '2360 ', MinuteOfHour",
        "3, '2350 ', '23:50', not a time",
        "4, 0028H, '     ', needs an arrival and a departure",
        "4, '     0028H', '0027 0028H', needs an arrival and a departure"
    })
    void aFieldThatCannotBeReadRejectsOnlyItsSchedule(int line, String good, String bad, String expected) {
        List<ParseResult<TimetableRecord>> results = Read.all(parser, with(line, good, bad));
        assertThat(results.getFirst()).isInstanceOfSatisfying(ParseResult.Rejected.class, rejected -> {
            assertThat(rejected.offset()).isEqualTo(2);
            assertThat(rejected.error().detail()).contains(expected);
            assertThat(rejected.raw()).startsWith("BS").contains("LTNRTHGTY");
        });
        assertThat(results.getLast()).isInstanceOf(ParseResult.Parsed.class);
    }

    @Test
    void aScheduleWithoutStopsIsRejected() {
        String file = join(List.of(lines.get(0), lines.get(1), lines.get(7)));
        assertThat(Read.all(parser, file)).singleElement().isInstanceOf(ParseResult.Rejected.class);
    }

    /** Files that somebody has opened on Windows have other line ends. That changes nothing. */
    @Test
    void lineEndsDoNotMatter() {
        assertThat(Read.all(parser, String.join("\r\n", lines) + "\r\n")).isEqualTo(Read.all(parser, join(lines)));
        assertThat(Read.all(parser, String.join("\n", lines))).isEqualTo(Read.all(parser, join(lines)));
    }

    @Test
    void withoutItsTrailerAFileIsTruncated() {
        ContractViolation.Code truncated = ContractViolation.Code.TRUNCATED;
        violates(join(lines.subList(0, 7)), truncated, "ZZ record is missing");
        violates(join(lines.subList(0, 1)), truncated, "ZZ record is missing");
        violates(join(lines.subList(0, 4)), truncated, "ends within a schedule");
        violates(join(lines).substring(0, 500), truncated, "is cut off");
    }

    @Test
    void theOrderOfTheRecordsIsFixed() {
        ContractViolation.Code malformed = ContractViolation.Code.MALFORMED;
        violates("", ContractViolation.Code.EMPTY, "not even a header");
        violates(join(lines.subList(1, 8)), malformed, "line 1: expected HD");
        violates(join(List.of(lines.get(0), lines.get(3))), malformed, "line 2: expected BS or ZZ");
        violates(join(List.of(lines.get(0), lines.get(1), lines.get(2), lines.get(4))), malformed, "expected LO");
        violates(join(lines) + lines.get(1) + "\n", malformed, "nothing may follow ZZ");
        violates(with(2, "RA ", "RA"), malformed, "79 characters");
        violates(with(0, "260326", "310226"), malformed, "line 1");
        violates(with(0, "1700", "17:0"), malformed, "not a time");
    }

    // --- Delay reports -----------------------------------------------------------------------

    @Test
    void aDelayReport() throws IOException {
        String file = new String(Read.sample("valid/csv.delay-reports.csv"), StandardCharsets.UTF_8);
        assertThat(Read.only(DelayReport.PARSER, file, StandardCharsets.UTF_8))
                .isEqualTo(new DelayReport(
                        TrainUid.parse("60100/2026-03-28"),
                        "NRTHGTY",
                        1,
                        2,
                        17,
                        new DelayCause("61"),
                        "RU",
                        Instant.parse("2026-03-31T03:00:00Z")));
    }

    @ParameterizedTest
    @CsvSource({
        "'1,2,17', '0,2,17', start at 1",
        "'1,2,17', '1,0,17', start at 1",
        "'1,2,17', '1,2,0', start at 1",
        "'1,2,17', '1,2,many', many",
        "61, 41, not a delay cause",
        "RU, US, unknown party",
        "2026-03-31T03:00:00Z, 2026-03-31, could not be parsed"
    })
    void aBadDelayReportIsRejected(String good, String bad, String expected) throws IOException {
        String file = new String(Read.sample("valid/csv.delay-reports.csv"), StandardCharsets.UTF_8);
        assertThat(Read.all(DelayReport.PARSER, file.replace(good, bad)))
                .singleElement()
                .isInstanceOfSatisfying(
                        ParseResult.Rejected.class,
                        rejected -> assertThat(rejected.error().detail()).contains(expected));
    }
}
