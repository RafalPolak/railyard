package io.railyard.parsers;

import io.railyard.domain.TrainUid;
import io.railyard.domain.WagonEvent;
import java.nio.charset.Charset;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.ResolverStyle;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.regex.Pattern;

/** Partner B's wagon movements: Latin-2, semicolons, CRLF, Polish codes, and local times without an offset. */
public final class PartnerBMovements {

    private static final DateTimeFormatter CLOCK =
            DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss").withResolverStyle(ResolverStyle.STRICT);

    /**
     * UTF-8 read as Latin-2 never fails to decode, it only turns every Polish letter into two wrong ones. So the letters
     * themselves have to be checked.
     */
    private static final Pattern PARTNERS_LETTERS = Pattern.compile("[A-Za-zĄĆĘŁŃÓŚŹŻąćęłńóśźż .-]+");

    private static final Map<String, WagonEvent.Type> TYPES = Map.of(
            "PRZ", WagonEvent.Type.ARRIVED,
            "OGL", WagonEvent.Type.INSPECTED,
            "USZ", WagonEvent.Type.BAD_ORDERED,
            "GOR", WagonEvent.Type.HUMPED,
            "KLA", WagonEvent.Type.CLASSIFIED,
            "ZES", WagonEvent.Type.ASSEMBLED,
            "ODJ", WagonEvent.Type.DEPARTED,
            "DOR", WagonEvent.Type.DELIVERED,
            "ZWO", WagonEvent.Type.RELEASED);

    public static final CsvParser<WagonMovement> PARSER = new CsvParser<>(
            Charset.forName("ISO-8859-2"),
            ";",
            "\r\n",
            List.of(
                    "Nr_wagonu",
                    "Zdarzenie",
                    "Kod_punktu",
                    "Nazwa_punktu",
                    "Czas_zdarzenia",
                    "Nr_pociagu",
                    "Data_odjazdu",
                    "Tor",
                    "Czas_zgloszenia"),
            PartnerBMovements::movement);

    private PartnerBMovements() {}

    private static WagonMovement movement(List<String> cells) {
        if (!PARTNERS_LETTERS.matcher(cells.get(3)).matches()) {
            throw new ContractViolation(
                    ContractViolation.Code.WRONG_ENCODING, "not a place name in Latin-2: " + cells.get(3));
        }
        WagonEvent.Type type = TYPES.get(cells.get(1));
        if (type == null) {
            throw new IllegalArgumentException("unknown event '" + cells.get(1) + "'");
        }
        try {
            return new WagonMovement(
                    cells.get(0),
                    type,
                    "PARTNER_B",
                    cells.get(2),
                    local(cells.get(4)),
                    cells.get(5).isEmpty()
                            ? Optional.empty()
                            : Optional.of(new TrainUid(cells.get(5), LocalDate.parse(cells.get(6)))),
                    cells.get(7).isEmpty() ? OptionalInt.empty() : OptionalInt.of(Integer.parseInt(cells.get(7))),
                    local(cells.get(8)));
        } catch (DateTimeException unreadable) {
            throw new IllegalArgumentException(unreadable.getMessage(), unreadable);
        }
    }

    private static EventTime local(String text) {
        return new EventTime.Local(LocalDateTime.parse(text, CLOCK));
    }
}
