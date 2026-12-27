package io.railyard.sim.feed;

import io.railyard.domain.WagonEvent;
import io.railyard.sim.model.Network.Location;
import io.railyard.sim.model.Rng;
import io.railyard.sim.model.Scenario;
import io.railyard.sim.model.World;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;

/** Turns wagon events into what one partner reports about them, in batches of a fixed length. */
final class WagonReports {

    /**
     * One line of a partner's report. It can be wrong in ways the domain types do not allow, so the wagon number is
     * plain text and the location may be one that nobody knows.
     */
    record Report(
            String wagonNumber,
            WagonEvent event,
            Location location,
            boolean unknownLocation,
            Instant eventTime,
            Instant reportedAt) {

        /** How the ground truth names the report if something is wrong with it. */
        String subject() {
            return event.wagon().digits() + " " + event.type() + " " + event.at();
        }
    }

    private static final Duration LONGEST_LAG = Duration.ofDays(10);

    private WagonReports() {}

    /** The reports of one partner by the end of the batch they belong to, in the order they are written. */
    static SortedMap<Instant, List<Report>> batches(World world, String reporter, Duration length, Faults faults) {
        Rng rng = Rng.of(world.seed(), "reports/" + reporter);
        SortedMap<Instant, List<Report>> batches = new TreeMap<>();
        for (WagonEvent event : world.history().wagonEvents()) {
            Location location = world.network().location(event.location());
            if (location.reporters().contains(reporter)) {
                Report report = report(world, reporter, event, location, rng, faults);
                List<Report> batch = batches.computeIfAbsent(endOfBatch(report, length), end -> new ArrayList<>());
                batch.add(report);
                if (faults.strike(Fault.DUPLICATE, report.subject())) {
                    batch.add(report);
                }
            }
        }
        batches.values().forEach(batch -> {
            batch.sort(Comparator.comparing(Report::eventTime));
            for (int i = 0; i < batch.size(); i++) {
                if (faults.strike(Fault.OUT_OF_ORDER, batch.get(i).subject())) {
                    batch.add(faults.rng().below(batch.size()), batch.remove(i));
                }
            }
        });
        return batches;
    }

    private static Report report(
            World world, String reporter, WagonEvent event, Location location, Rng rng, Faults faults) {
        String subject = event.wagon().digits() + " " + event.type() + " " + event.at();
        // Where two partners report the same event, the second one's clock is a little off.
        boolean ownClock = location.reporters().getFirst().equals(reporter);
        Instant eventTime =
                ownClock ? event.at() : event.at().plus(rng.between(Duration.ofSeconds(-90), Duration.ofSeconds(90)));

        Duration lag = Duration.ofMinutes(1).plus(rng.around(Duration.ofMinutes(4), 0.6));
        if (faults.strike(Fault.LATE, subject)) {
            Duration late = faults.rng().around(Duration.ofHours(6), 1.2);
            lag = lag.plus(late.compareTo(LONGEST_LAG) < 0 ? late : LONGEST_LAG);
        }
        Instant reportedAt = afterOutage(world, reporter, event.at().plus(lag));

        String number = event.wagon().digits();
        if (faults.strike(Fault.INVALID_CHECK_DIGIT, subject)) {
            int digit = number.charAt(11) - '0';
            number = number.substring(0, 11) + (digit + 1 + faults.rng().below(9)) % 10;
        }
        boolean unknown = faults.strike(Fault.UNKNOWN_LOCATION, subject);
        return new Report(number, event, location, unknown, eventTime, reportedAt);
    }

    private static Instant afterOutage(World world, String reporter, Instant reportedAt) {
        for (Scenario.Outage outage : world.scenario().outages()) {
            Instant back = world.hour(outage.toHour());
            if (outage.reporter().equals(reporter)
                    && !reportedAt.isBefore(world.hour(outage.fromHour()))
                    && reportedAt.isBefore(back)) {
                return back;
            }
        }
        return reportedAt;
    }

    private static Instant endOfBatch(Report report, Duration length) {
        long seconds = length.toSeconds();
        return Instant.ofEpochSecond((report.reportedAt().getEpochSecond() / seconds + 1) * seconds);
    }
}
