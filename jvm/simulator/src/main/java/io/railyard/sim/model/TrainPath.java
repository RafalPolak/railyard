package io.railyard.sim.model;

import io.railyard.sim.model.Network.Location;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZonedDateTime;
import java.util.List;

/**
 * A line in the timetable: which train calls where, and when. Times after the departure are kept as elapsed seconds,
 * because that is what a train does; clocks at the stops may jump in between.
 *
 * @param uid the schedule identifier in the timetable feed, stable while the schedule is changed
 * @param days Monday to Sunday, {@code 1} = runs
 * @param departure local time at the first stop
 */
public record TrainPath(String uid, String trainNumber, String ru, String days, LocalTime departure, List<Stop> stops) {

    /** Arrival and departure in seconds after the train left its origin. Equal in between means it does not stop. */
    public record Stop(Location location, int arrival, int departure) {}

    /** Where the train begins. */
    public Location origin() {
        return stops.getFirst().location;
    }

    /** Where it ends. */
    public Location terminus() {
        return stops.getLast().location;
    }

    /** Whether the timetable has the train on this weekday. Changes to single days are not in here. */
    public boolean runsOn(LocalDate date) {
        return days.charAt(date.getDayOfWeek().getValue() - 1) == '1';
    }

    /** The same train at another time. All stops move with it. */
    public TrainPath departingAt(LocalTime newDeparture) {
        return new TrainPath(uid, trainNumber, ru, days, newDeparture, stops);
    }

    /**
     * The one conversion from local time to the time line. In spring a departure in the skipped hour moves to one hour
     * later; in autumn a departure in the repeated hour means the first of the two.
     */
    public Instant originDeparture(LocalDate date) {
        return ZonedDateTime.of(date, departure, origin().timezone()).toInstant();
    }

    /** What the printed timetable says: the clock at the stop on a day without a clock change. */
    public LocalTime printed(Stop stop, int elapsed) {
        LocalDateTime atOrigin = LocalDate.EPOCH.atTime(departure).plusSeconds(elapsed);
        int shift = standardOffset(stop.location) - standardOffset(origin());
        return atOrigin.plusSeconds(shift).toLocalTime();
    }

    private static int standardOffset(Location location) {
        return location.timezone()
                .getRules()
                .getStandardOffset(Instant.parse("2026-01-01T00:00:00Z"))
                .getTotalSeconds();
    }
}
