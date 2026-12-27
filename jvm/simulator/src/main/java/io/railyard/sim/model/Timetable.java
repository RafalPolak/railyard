package io.railyard.sim.model;

import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The permanent timetable plus the short-term changes to it: cancelled, re-timed and additional trains, some of them
 * changed again or withdrawn before the day comes.
 */
public record Timetable(List<TrainPath> permanent, List<Change> changes) {

    /** What a change does to a schedule that was announced before. */
    public enum Transaction {
        NEW,
        REVISE,
        DELETE
    }

    /** Short-term planning indicator. */
    public enum Stp {
        PERMANENT,
        OVERLAY,
        NEW,
        CANCELLED
    }

    /** A change to one train on one date, made public on the day {@code announced}. */
    public record Change(LocalDate announced, Transaction transaction, Stp stp, LocalDate date, TrainPath path) {}

    private static final double CANCELLED = 0.02;
    private static final double RETIMED = 0.06;
    private static final double SECOND_THOUGHTS = 0.25;
    private static final double EXTRA_TRAIN = 0.4;

    /** The trains of the network, with random changes for each day. */
    static Timetable plan(Network network, LocalDate start, int days, long seed) {
        List<TrainPath> permanent = network.trainPaths();
        List<Change> changes = new ArrayList<>();
        for (int day = 0; day < days; day++) {
            LocalDate date = start.plusDays(day);
            LocalDate first = date.minusDays(3);
            LocalDate second = date.minusDays(1);
            Rng rng = Rng.of(seed, "timetable/" + date);
            for (TrainPath path : permanent) {
                if (!path.runsOn(date)) {
                    continue;
                }
                if (rng.chance(CANCELLED)) {
                    changes.add(new Change(first, Transaction.NEW, Stp.CANCELLED, date, path));
                    if (rng.chance(SECOND_THOUGHTS)) {
                        changes.add(new Change(second, Transaction.DELETE, Stp.CANCELLED, date, path));
                    }
                } else if (rng.chance(RETIMED)) {
                    changes.add(new Change(first, Transaction.NEW, Stp.OVERLAY, date, retimed(path, rng)));
                    if (rng.chance(SECOND_THOUGHTS)) {
                        changes.add(new Change(second, Transaction.REVISE, Stp.OVERLAY, date, retimed(path, rng)));
                    }
                }
            }
            if (rng.chance(EXTRA_TRAIN)) {
                TrainPath like = retimed(rng.pick(permanent), rng);
                String number = Integer.toString(69000 + day);
                changes.add(new Change(
                        first,
                        Transaction.NEW,
                        Stp.NEW,
                        date,
                        new TrainPath("X" + number, number, like.ru(), like.days(), like.departure(), like.stops())));
            }
        }
        changes.sort(Comparator.comparing(Change::announced));
        return new Timetable(permanent, List.copyOf(changes));
    }

    /** Later by 15 to 90 minutes, or earlier when that would move the train to the next day. */
    private static TrainPath retimed(TrainPath path, Rng rng) {
        int minutes = 5 * (3 + rng.below(16));
        LocalTime later = path.departure().plusMinutes(minutes);
        return path.departingAt(
                later.isAfter(path.departure()) ? later : path.departure().minusMinutes(minutes));
    }

    /** The changes that count on a day, after everything announced until then has been applied in order. */
    public Collection<Change> inForce(LocalDate asOf) {
        /** A later change replaces an earlier one of the same train, day and kind. */
        record Key(String uid, LocalDate date, Stp stp) {}
        Map<Key, Change> state = new LinkedHashMap<>();
        for (Change change : changes) {
            Key key = new Key(change.path.uid(), change.date, change.stp);
            if (change.announced.isAfter(asOf)) {
                continue;
            }
            if (change.transaction == Transaction.DELETE) {
                state.remove(key);
            } else {
                state.put(key, change);
            }
        }
        return state.values();
    }

    /** The trains that are planned to leave their origin on this date. */
    public List<TrainPath> effective(LocalDate date) {
        Map<String, TrainPath> trains = new LinkedHashMap<>();
        permanent.stream().filter(path -> path.runsOn(date)).forEach(path -> trains.put(path.uid(), path));
        for (Change change : inForce(date)) {
            if (!change.date.equals(date)) {
                continue;
            }
            if (change.stp == Stp.CANCELLED) {
                trains.remove(change.path.uid());
            } else {
                trains.put(change.path.uid(), change.path);
            }
        }
        return List.copyOf(trains.values());
    }
}
