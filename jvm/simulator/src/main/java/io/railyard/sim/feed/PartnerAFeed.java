package io.railyard.sim.feed;

import io.railyard.domain.TrainUid;
import io.railyard.domain.WagonEvent;
import io.railyard.sim.feed.WagonReports.Report;
import io.railyard.sim.model.World;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

/** Partner A: one TAF-inspired XML message per hour, announced by a {@code .done} marker. */
final class PartnerAFeed {

    static final String REPORTER = "RA";
    private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ssXXX");
    private static final DateTimeFormatter FILE_TIME =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmm'Z'").withZone(ZoneOffset.UTC);

    private PartnerAFeed() {}

    /** One file for each hour in which partner A has something to report. */
    static List<FeedItem> items(World world, Faults faults) {
        List<FeedItem> items = new ArrayList<>();
        WagonReports.batches(world, REPORTER, Duration.ofHours(1), faults).forEach((end, reports) -> {
            String id = "WMM_" + REPORTER + "_" + FILE_TIME.format(end);
            FeedItem.RemoteFile file = new FeedItem.RemoteFile(
                    Target.FTP_A,
                    "outbox/" + id + ".xml",
                    message(id, end, reports).getBytes(StandardCharsets.UTF_8),
                    FeedItem.Handover.MARKER,
                    end.plusSeconds(120));
            items.addAll(faults.deliver(file, new byte[0]));
        });
        return items;
    }

    // Every value is a code, a number or a timestamp, so nothing needs escaping.
    private static String message(String id, Instant sent, List<Report> reports) {
        StringBuilder xml = new StringBuilder("""
                <?xml version="1.0" encoding="UTF-8"?>
                <WagonMovementMessage xmlns="urn:railyard:taf:wagon-movement:1.0">
                  <MessageHeader>
                    <MessageIdentifier>%s</MessageIdentifier>
                    <MessageDateTime>%s</MessageDateTime>
                    <Sender>%s</Sender>
                  </MessageHeader>
                """.formatted(id, timestamp(sent, ZoneOffset.UTC), REPORTER));
        for (Report report : reports) {
            ZoneId zone = report.location().timezone();
            xml.append("  <WagonMovement>\n");
            element(xml, "WagonNumberFreight", report.wagonNumber());
            element(xml, "EventType", report.event().type());
            String code =
                    report.unknownLocation() ? "XA99999" : report.location().code();
            xml.append("    <Location><CountryCodeISO>%s</CountryCodeISO>".formatted(code.substring(0, 2)))
                    .append("<LocationPrimaryCode>%s</LocationPrimaryCode></Location>\n".formatted(code.substring(2)));
            element(xml, "EventDateTime", timestamp(report.eventTime(), zone));
            report.event().onTrain().ifPresent(train -> onTrain(xml, train));
            if (report.event() instanceof WagonEvent.Classified classified) {
                element(xml, "ClassificationTrack", classified.track());
            }
            element(xml, "ReportedDateTime", timestamp(report.reportedAt(), zone));
            xml.append("  </WagonMovement>\n");
        }
        return xml.append("</WagonMovementMessage>\n").toString();
    }

    private static void onTrain(StringBuilder xml, TrainUid train) {
        element(xml, "OperationalTrainNumber", train.trainNumber());
        element(xml, "OriginDepartureDate", train.originDepartureDate());
    }

    private static void element(StringBuilder xml, String name, Object value) {
        xml.append("    <%s>%s</%s>\n".formatted(name, value, name));
    }

    private static String timestamp(Instant instant, ZoneId zone) {
        return TIMESTAMP.format(instant.atZone(zone));
    }
}
