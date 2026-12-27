package io.railyard.sim.feed;

import io.railyard.sim.model.History.Incident;
import io.railyard.sim.model.Network.DelayCode;
import io.railyard.sim.model.World;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The infrastructure manager's delay reports: who made which train late. The report for a day appears the next morning.
 * Companies argue about the blame, so for up to a week later corrected lines follow in {@code _R<n>} files.
 */
final class DelayReportFeed {

    private static final int PUBLICATION_HOUR = 5;
    /** Shorter delays are nobody's fault. */
    private static final int THRESHOLD_SECONDS = 180;

    private DelayReportFeed() {}

    /** One file per day of the simulation, and one more for each morning with corrections. */
    static List<FeedItem> items(World world, Faults faults) {
        List<FeedItem> items = new ArrayList<>();
        for (int day = 0; day < world.days(); day++) {
            LocalDate serviceDate = world.start().plusDays(day);
            Map<Integer, Csv> byPublicationDay = new TreeMap<>();
            byPublicationDay.put(day + 1, csv());
            for (Incident incident : world.history().incidents()) {
                if (!incident.run().uid().originDepartureDate().equals(serviceDate)
                        || incident.seconds() < THRESHOLD_SECONDS) {
                    continue;
                }
                String subject =
                        incident.run().uid() + " " + incident.location().tiploc();
                DelayCode truth = incident.cause();
                if (faults.strike(Fault.RESTATEMENT, subject)) {
                    DelayCode mistake = faults.rng()
                            .pick(world.network().delayCodes().stream()
                                    .filter(code ->
                                            code.weight() > 0 && !code.party().equals(truth.party()))
                                    .toList());
                    int corrected = day + 2 + faults.rng().below(6);
                    line(world, byPublicationDay, day + 1, incident, mistake, 1);
                    line(world, byPublicationDay, corrected, incident, truth, 2);
                } else {
                    line(world, byPublicationDay, day + 1, incident, truth, 1);
                }
            }
            int restatement = 0;
            for (Map.Entry<Integer, Csv> report : byPublicationDay.entrySet()) {
                String name = "outbox/delays_" + serviceDate.format(DateTimeFormatter.BASIC_ISO_DATE)
                        + (restatement == 0 ? "" : "_R" + restatement) + ".csv";
                restatement++;
                items.addAll(faults.deliver(
                        new FeedItem.RemoteFile(
                                Target.SFTP,
                                name,
                                report.getValue().bytes(StandardCharsets.UTF_8),
                                FeedItem.Handover.RENAME,
                                world.at(report.getKey(), PUBLICATION_HOUR)),
                        new byte[0]));
            }
        }
        return items;
    }

    private static Csv csv() {
        return new Csv(
                ",",
                "\n",
                "train_number",
                "origin_departure_date",
                "tiploc",
                "cause_seq",
                "version",
                "minutes",
                "cause_code",
                "responsible_party",
                "recorded_at");
    }

    private static void line(
            World world, Map<Integer, Csv> reports, int day, Incident incident, DelayCode cause, int version) {
        Instant recordedAt = world.at(day, PUBLICATION_HOUR);
        reports.computeIfAbsent(day, key -> csv())
                .row(
                        incident.run().uid().trainNumber(),
                        incident.run().uid().originDepartureDate(),
                        incident.location().tiploc(),
                        incident.sequence(),
                        version,
                        Math.round(incident.seconds() / 60.0),
                        cause.code(),
                        cause.party(),
                        recordedAt);
    }
}
