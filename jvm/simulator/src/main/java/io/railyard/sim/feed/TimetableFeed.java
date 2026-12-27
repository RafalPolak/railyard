package io.railyard.sim.feed;

import io.railyard.sim.model.Timetable.Change;
import io.railyard.sim.model.Timetable.Stp;
import io.railyard.sim.model.Timetable.Transaction;
import io.railyard.sim.model.TrainPath;
import io.railyard.sim.model.TrainPath.Stop;
import io.railyard.sim.model.World;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

/**
 * The infrastructure manager's timetable in 80-column records: everything once a week, the changes every other day.
 * Published at 18:00 for the days that follow.
 */
final class TimetableFeed {

    private static final DateTimeFormatter DDMMYY = DateTimeFormatter.ofPattern("ddMMyy");
    private static final DateTimeFormatter YYMMDD = DateTimeFormatter.ofPattern("yyMMdd");
    private static final int PUBLICATION_HOUR = 18;

    private TimetableFeed() {}

    /** One file for each evening, from the one before the simulation begins. */
    static List<FeedItem> items(World world, Faults faults) {
        // The timetable year started before the simulation, as in real life.
        LocalDate validFrom = world.start().minusMonths(3);
        LocalDate validTo = validFrom.plusYears(1);
        List<FeedItem> items = new ArrayList<>();
        for (int day = -1; day < world.days() - 1; day++) {
            LocalDate published = world.start().plusDays(day);
            boolean full = (day + 1) % 7 == 0;
            StringBuilder file = new StringBuilder(header(published, day + 2, full, validTo));
            if (full) {
                world.timetable()
                        .permanent()
                        .forEach(path ->
                                schedule(file, Transaction.NEW, Stp.PERMANENT, path, validFrom, validTo, path.days()));
                world.timetable().inForce(published).stream()
                        .filter(change -> change.date().isAfter(published))
                        .forEach(change -> change(file, Transaction.NEW, change));
            } else {
                world.timetable().changes().stream()
                        .filter(change -> change.announced().equals(published))
                        .forEach(change -> change(file, change.transaction(), change));
            }
            file.append(record("ZZ"));
            String name = "outbox/timetable_%s_%s.cif"
                    .formatted(full ? "F" : "U", published.format(DateTimeFormatter.BASIC_ISO_DATE));
            items.addAll(faults.deliver(
                    new FeedItem.RemoteFile(
                            Target.SFTP,
                            name,
                            file.toString().getBytes(StandardCharsets.US_ASCII),
                            FeedItem.Handover.RENAME,
                            world.at(day, PUBLICATION_HOUR)),
                    new byte[0]));
        }
        return items;
    }

    private static String header(LocalDate published, int number, boolean full, LocalDate validTo) {
        return record(
                "HD",
                pad("RAILYARD.IM", 20),
                published.format(DDMMYY),
                "%02d00".formatted(PUBLICATION_HOUR),
                "TT%05d".formatted(number),
                number == 1 ? pad("", 7) : "TT%05d".formatted(number - 1),
                full ? "F" : "U",
                "A",
                published.plusDays(1).format(DDMMYY),
                validTo.format(DDMMYY));
    }

    private static void change(StringBuilder file, Transaction transaction, Change change) {
        StringBuilder onlyThatDay = new StringBuilder("0000000");
        onlyThatDay.setCharAt(change.date().getDayOfWeek().getValue() - 1, '1');
        schedule(file, transaction, change.stp(), change.path(), change.date(), change.date(), onlyThatDay.toString());
    }

    private static void schedule(
            StringBuilder file,
            Transaction transaction,
            Stp stp,
            TrainPath path,
            LocalDate from,
            LocalDate to,
            String days) {
        file.append(record(
                "BS",
                transaction.name().substring(0, 1),
                path.uid(),
                from.format(YYMMDD),
                to.format(YYMMDD),
                days,
                " ",
                "F",
                "H2",
                pad(path.trainNumber(), 8),
                pad("", 39),
                stp.name().substring(0, 1)));
        if (transaction == Transaction.DELETE || stp == Stp.CANCELLED) {
            return;
        }
        file.append(record("BX", pad("", 9), path.ru()));
        List<Stop> stops = path.stops();
        Stop first = stops.getFirst();
        file.append(record("LO", tiploc(first), time(path, first, first.departure()), pad("", 14), "TB"));
        for (Stop stop : stops.subList(1, stops.size() - 1)) {
            boolean calls = stop.arrival() < stop.departure();
            file.append(record(
                    "LI",
                    tiploc(stop),
                    calls ? time(path, stop, stop.arrival()) : pad("", 5),
                    calls ? time(path, stop, stop.departure()) : pad("", 5),
                    calls ? pad("", 5) : time(path, stop, stop.arrival()),
                    pad("", 17),
                    calls ? "T" : ""));
        }
        Stop last = stops.getLast();
        file.append(record("LT", tiploc(last), time(path, last, last.arrival()), pad("", 10), "TF"));
    }

    private static String tiploc(Stop stop) {
        return pad(stop.location().tiploc(), 8);
    }

    /** Local time with {@code H} for half a minute. The reader has to notice midnight. */
    private static String time(TrainPath path, Stop stop, int elapsed) {
        LocalTime printed = path.printed(stop, elapsed);
        return printed.format(DateTimeFormatter.ofPattern("HHmm")) + (printed.getSecond() == 30 ? "H" : " ");
    }

    private static String pad(String text, int width) {
        return text + " ".repeat(width - text.length());
    }

    private static String record(String... fields) {
        return pad(String.join("", fields), 80) + "\n";
    }
}
