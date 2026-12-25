package io.railyard.parsers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.railyard.domain.TrainUid;
import io.railyard.domain.WagonEvent;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Partner A and partner B: two formats, one meaning. */
class WagonMovementParsersTest {

    private static final Charset LATIN_2 = Charset.forName("ISO-8859-2");
    private static final String HEADER =
            "Nr_wagonu;Zdarzenie;Kod_punktu;Nazwa_punktu;Czas_zdarzenia;Nr_pociagu;Data_odjazdu;Tor;Czas_zgloszenia\r\n";
    private static final String GOOD_LINE =
            "218124712173;PRZ;ZBD;Żabi Dół;2026-03-29 04:15:00;60400;2026-03-28;;2026-03-29 04:18:00\r\n";

    private static ContractViolation.Code violation(FileParser<?> parser, byte[] content) {
        try {
            Read.all(parser, content);
        } catch (ContractViolation violation) {
            assertThat(violation).hasToString(violation.code() + ": " + violation.getMessage());
            return violation.code();
        }
        throw new AssertionError("the file was accepted");
    }

    // --- Partner A ---------------------------------------------------------------------------

    @Test
    void xmlTimesAreExact() throws IOException {
        List<ParseResult<WagonMovement>> results =
                Read.all(new TafXmlParser(), Read.sample("valid/taf.wagon-movement-1.0.xml"));
        assertThat(results)
                .hasSize(2)
                .first()
                .isEqualTo(new ParseResult.Parsed<>(
                        1,
                        new WagonMovement(
                                "218124712173",
                                WagonEvent.Type.ARRIVED,
                                "TAF",
                                "XA10010",
                                new EventTime.Exact(Instant.parse("2026-03-29T00:59:30Z")),
                                Optional.of(TrainUid.parse("60100/2026-03-28")),
                                OptionalInt.empty(),
                                new EventTime.Exact(Instant.parse("2026-03-29T01:02:00Z")))));
        assertThat(results.getLast()).isInstanceOfSatisfying(ParseResult.Parsed.class, parsed -> {
            assertThat(parsed.offset()).isEqualTo(2);
            assertThat(((WagonMovement) parsed.value()).track()).hasValue(7);
            assertThat(((WagonMovement) parsed.value()).train()).isEmpty();
        });
    }

    @Test
    void unknownXmlElementsAreIgnored() throws IOException {
        String extended = new String(Read.sample("valid/taf.wagon-movement-1.0.xml"), StandardCharsets.UTF_8)
                .replace("<EventType>", "<!-- new --><Brake><Type>K</Type></Brake><EventType>");
        assertThat(Read.all(new TafXmlParser(), extended))
                .isEqualTo(Read.all(new TafXmlParser(), Read.sample("valid/taf.wagon-movement-1.0.xml")));
    }

    @ParameterizedTest
    @CsvSource({
        "CLASSIFIED, TELEPORTED, TELEPORTED",
        "2026-03-29T03:41:00+02:00, 2026-03-29T03:41:00, could not be parsed",
        "2026-03-29T03:41:00+02:00, 2026-02-30T03:41:00+02:00, could not be parsed",
        "<ClassificationTrack>7, <ClassificationTrack>seven, seven"
    })
    void aBadXmlRecordDoesNotSpoilItsNeighbour(String good, String bad, String expected) throws IOException {
        String xml = new String(Read.sample("valid/taf.wagon-movement-1.0.xml"), StandardCharsets.UTF_8);
        List<ParseResult<WagonMovement>> results = Read.all(new TafXmlParser(), xml.replace(good, bad));
        assertThat(results.getFirst()).isInstanceOf(ParseResult.Parsed.class);
        assertThat(results.getLast()).isInstanceOfSatisfying(ParseResult.Rejected.class, rejected -> {
            assertThat(rejected.offset()).isEqualTo(2);
            assertThat(rejected.error().detail()).contains(expected);
            assertThat(rejected.raw()).contains("218124712173");
        });
    }

    @Test
    void aMissingXmlFieldIsNamed() throws IOException {
        String xml = new String(Read.sample("valid/taf.wagon-movement-1.0.xml"), StandardCharsets.UTF_8)
                .replace("<OriginDepartureDate>2026-03-28</OriginDepartureDate>", "");
        assertThat(Read.all(new TafXmlParser(), xml).getFirst())
                .isInstanceOfSatisfying(
                        ParseResult.Rejected.class,
                        rejected -> assertThat(rejected.error().detail()).isEqualTo("OriginDepartureDate is missing"));
    }

    @Test
    void brokenXmlFilesAreViolations() throws IOException {
        assertThat(violation(new TafXmlParser(), Read.sample("invalid/taf.wagon-movement-1.0.truncated.xml")))
                .isEqualTo(ContractViolation.Code.TRUNCATED);
        assertThat(violation(new TafXmlParser(), "<Other/>".getBytes(StandardCharsets.UTF_8)))
                .isEqualTo(ContractViolation.Code.MALFORMED);
        assertThat(violation(new TafXmlParser(), "no xml".getBytes(StandardCharsets.UTF_8)))
                .isEqualTo(ContractViolation.Code.MALFORMED);
    }

    @Test
    void xmlCannotReadOtherFiles() {
        String attack = """
                <!DOCTYPE x [<!ENTITY secret SYSTEM "file:///etc/hostname">]>
                <WagonMovementMessage><WagonMovement><EventType>&secret;</EventType></WagonMovement></WagonMovementMessage>
                """;
        assertThatThrownBy(() -> Read.all(new TafXmlParser(), attack)).isInstanceOf(ContractViolation.class);
    }

    // --- Partner B ---------------------------------------------------------------------------

    @Test
    void csvTimesStayLocal() {
        assertThat(Read.only(PartnerBMovements.PARSER, HEADER + GOOD_LINE, LATIN_2))
                .isEqualTo(new WagonMovement(
                        "218124712173",
                        WagonEvent.Type.ARRIVED,
                        "PARTNER_B",
                        "ZBD",
                        new EventTime.Local(LocalDateTime.of(2026, 3, 29, 4, 15)),
                        Optional.of(TrainUid.parse("60400/2026-03-28")),
                        OptionalInt.empty(),
                        new EventTime.Local(LocalDateTime.of(2026, 3, 29, 4, 18))));
    }

    @ParameterizedTest
    @CsvSource({
        "PRZ, ARRIVED",
        "OGL, INSPECTED",
        "USZ, BAD_ORDERED",
        "GOR, HUMPED",
        "KLA, CLASSIFIED",
        "ZES, ASSEMBLED",
        "ODJ, DEPARTED",
        "DOR, DELIVERED",
        "ZWO, RELEASED"
    })
    void polishEventCodes(String code, WagonEvent.Type type) {
        String line = "218124712173;" + code + ";SWK;Stara Wólka;2026-03-29 04:15:00;;;4;2026-03-29 04:18:00\r\n";
        WagonMovement movement = Read.only(PartnerBMovements.PARSER, HEADER + line, LATIN_2);
        assertThat(movement.type()).isEqualTo(type);
        assertThat(movement.track()).hasValue(4);
    }

    @ParameterizedTest
    @CsvSource({
        "PRZ, XYZ, unknown event 'XYZ'",
        "2026-03-29 04:15:00, 2026-02-29 04:15:00, 2026-02-29",
        "2026-03-28, , could not be parsed",
        "60400, 6, 4 to 8 digits",
        ";;, ;, 8 cells instead of 9"
    })
    void aBadCsvLineDoesNotSpoilItsNeighbour(String good, String bad, String expected) {
        String line = GOOD_LINE.replaceFirst(good, bad == null ? "" : bad);
        List<ParseResult<WagonMovement>> results =
                Read.all(PartnerBMovements.PARSER, (HEADER + line + GOOD_LINE).getBytes(LATIN_2));
        assertThat(results.getFirst()).isInstanceOfSatisfying(ParseResult.Rejected.class, rejected -> {
            assertThat(rejected.offset()).isEqualTo(2);
            assertThat(rejected.error().detail()).contains(expected);
        });
        assertThat(results.getLast()).isInstanceOf(ParseResult.Parsed.class);
    }

    @Test
    void brokenCsvFilesAreViolations() throws IOException {
        FileParser<WagonMovement> parser = PartnerBMovements.PARSER;
        assertThat(violation(parser, new byte[0])).isEqualTo(ContractViolation.Code.EMPTY);
        assertThat(violation(parser, (HEADER + GOOD_LINE).getBytes(StandardCharsets.UTF_8)))
                .isEqualTo(ContractViolation.Code.WRONG_ENCODING);
        assertThat(violation(parser, (HEADER + GOOD_LINE.substring(0, 50)).getBytes(LATIN_2)))
                .isEqualTo(ContractViolation.Code.TRUNCATED);
        assertThat(violation(parser, HEADER.replace("\r\n", "\n").getBytes(LATIN_2)))
                .isEqualTo(ContractViolation.Code.TRUNCATED);
        assertThat(violation(parser, "a;b\r\n".getBytes(LATIN_2))).isEqualTo(ContractViolation.Code.MALFORMED);
        assertThat(violation(parser, "x".repeat(20_000).getBytes(LATIN_2))).isEqualTo(ContractViolation.Code.MALFORMED);
        assertThat(violation(DelayReport.PARSER, new byte[] {'a', (byte) 0xFF, '\n'}))
                .isEqualTo(ContractViolation.Code.WRONG_ENCODING);
    }
}
