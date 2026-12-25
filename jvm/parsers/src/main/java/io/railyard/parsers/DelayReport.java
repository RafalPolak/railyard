package io.railyard.parsers;

import io.railyard.domain.DelayCause;
import io.railyard.domain.TrainUid;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

/**
 * One line of a delay report. Reports are corrected for days: the same train, place and sequence with a higher version
 * replaces the earlier statement.
 */
public record DelayReport(
        TrainUid train,
        String tiploc,
        int causeSequence,
        int version,
        int minutes,
        DelayCause cause,
        String responsibleParty,
        Instant recordedAt) {

    private static final List<String> PARTIES = List.of("IM", "RU", "EXTERNAL");

    public static final CsvParser<DelayReport> PARSER = new CsvParser<>(
            StandardCharsets.UTF_8,
            ",",
            "\n",
            List.of(
                    "train_number",
                    "origin_departure_date",
                    "tiploc",
                    "cause_seq",
                    "version",
                    "minutes",
                    "cause_code",
                    "responsible_party",
                    "recorded_at"),
            DelayReport::of);

    public DelayReport {
        if (causeSequence < 1 || version < 1 || minutes < 1) {
            throw new IllegalArgumentException("sequence, version and minutes start at 1");
        }
        if (!PARTIES.contains(responsibleParty)) {
            throw new IllegalArgumentException("unknown party '" + responsibleParty + "'");
        }
    }

    private static DelayReport of(List<String> cells) {
        try {
            return new DelayReport(
                    new TrainUid(cells.get(0), LocalDate.parse(cells.get(1))),
                    cells.get(2),
                    Integer.parseInt(cells.get(3)),
                    Integer.parseInt(cells.get(4)),
                    Integer.parseInt(cells.get(5)),
                    new DelayCause(cells.get(6)),
                    cells.get(7),
                    Instant.parse(cells.get(8)));
        } catch (DateTimeException unreadable) {
            throw new IllegalArgumentException(unreadable.getMessage(), unreadable);
        }
    }
}
