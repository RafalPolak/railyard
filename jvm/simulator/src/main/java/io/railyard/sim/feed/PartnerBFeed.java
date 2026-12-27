package io.railyard.sim.feed;

import io.railyard.domain.TrainUid;
import io.railyard.domain.WagonEvent;
import io.railyard.sim.feed.WagonReports.Report;
import io.railyard.sim.model.World;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Partner B: a CSV every quarter of an hour, in Latin-2 with Polish headers, straight from an old system. Times are
 * local and carry no offset; nothing tells the reader when an upload is complete.
 */
final class PartnerBFeed {

    static final String REPORTER = "RB";
    static final Charset LATIN_2 = Charset.forName("ISO-8859-2");
    private static final DateTimeFormatter LOCAL = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final ZoneId OFFICE = ZoneId.of("Europe/Vilnius");

    private PartnerBFeed() {}

    /** One file for each quarter of an hour in which partner B has something to report. */
    static List<FeedItem> items(World world, Faults faults) {
        List<FeedItem> items = new ArrayList<>();
        Map<LocalDate, Integer> filesPerDay = new HashMap<>();
        WagonReports.batches(world, REPORTER, Duration.ofMinutes(15), faults).forEach((end, reports) -> {
            LocalDate day = LocalDate.ofInstant(end, OFFICE);
            // Numbered, not named by time: in autumn 02:15 comes twice.
            String name = "export/RUCH_%s_%03d.csv"
                    .formatted(day.format(DateTimeFormatter.BASIC_ISO_DATE), filesPerDay.merge(day, 1, Integer::sum));
            Csv csv = csv(reports);
            FeedItem.RemoteFile file = new FeedItem.RemoteFile(
                    Target.FTP_B, name, csv.bytes(LATIN_2), FeedItem.Handover.PLAIN, end.plusSeconds(30));
            items.addAll(faults.deliver(file, csv.bytes(StandardCharsets.UTF_8)));
        });
        return items;
    }

    private static Csv csv(List<Report> reports) {
        Csv csv = new Csv(
                ";",
                "\r\n",
                "Nr_wagonu",
                "Zdarzenie",
                "Kod_punktu",
                "Nazwa_punktu",
                "Czas_zdarzenia",
                "Nr_pociagu",
                "Data_odjazdu",
                "Tor",
                "Czas_zgloszenia");
        for (Report report : reports) {
            ZoneId zone = report.location().timezone();
            csv.row(
                    report.wagonNumber(),
                    code(report.event()),
                    report.unknownLocation() ? "XXX" : report.location().localCode(),
                    report.location().localName(),
                    local(report.eventTime(), zone),
                    report.event().onTrain().map(TrainUid::trainNumber).orElse(""),
                    report.event()
                            .onTrain()
                            .map(train -> train.originDepartureDate().toString())
                            .orElse(""),
                    report.event() instanceof WagonEvent.Classified classified ? classified.track() : "",
                    local(report.reportedAt(), zone));
        }
        return csv;
    }

    private static String code(WagonEvent event) {
        return switch (event.type()) {
            case ARRIVED -> "PRZ";
            case INSPECTED -> "OGL";
            case BAD_ORDERED -> "USZ";
            case HUMPED -> "GOR";
            case CLASSIFIED -> "KLA";
            case ASSEMBLED -> "ZES";
            case DEPARTED -> "ODJ";
            case DELIVERED -> "DOR";
            case RELEASED -> "ZWO";
        };
    }

    private static String local(Instant instant, ZoneId zone) {
        return LOCAL.format(instant.atZone(zone));
    }
}
