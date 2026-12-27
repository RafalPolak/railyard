package io.railyard.sim.model;

import io.railyard.domain.TrainUid;
import io.railyard.domain.WagonEvent;
import io.railyard.domain.WagonNumber;
import io.railyard.sim.model.Network.DelayCode;
import io.railyard.sim.model.Network.Location;
import io.railyard.sim.model.Network.WagonType;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;

/** What really happened. The feeds tell parts of it, sometimes wrongly; tests compare the results with this. */
public record History(
        List<Wagon> fleet,
        List<TrainRun> runs,
        List<Passing> passings,
        List<Incident> incidents,
        List<WagonEvent> wagonEvents,
        List<Consignment> consignments) {

    /** A customer hands over a wagon and says where it has to go. */
    public record Consignment(WagonNumber wagon, Location origin, Location destination, Instant releasedAt) {}

    /** A wagon, and the company that it belongs to at the start. */
    public record Wagon(WagonNumber number, WagonType type, String keeper) {}

    /** A planned train on a certain day. */
    public record TrainRun(TrainUid uid, TrainPath path, Instant originDeparture) {

        /** The run of this train on this day. */
        static TrainRun of(TrainPath path, LocalDate date) {
            return new TrainRun(new TrainUid(path.trainNumber(), date), path, path.originDeparture(date));
        }

        /** What the timetable says about a stop, on the time line. */
        public Instant plannedArrival(int stop) {
            return originDeparture.plusSeconds(path.stops().get(stop).arrival());
        }

        /** What the timetable says about a stop, on the time line. */
        public Instant plannedDeparture(int stop) {
            return originDeparture.plusSeconds(path.stops().get(stop).departure());
        }
    }

    /** What the train describer can see. */
    public enum PassingKind {
        DEPARTURE,
        ARRIVAL,
        PASS,
        /** Taken off on the day itself, so the timetable still shows the train. */
        CANCELLED
    }

    /** A train at a timing point. {@code stop} counts from 0. */
    public record Passing(TrainRun run, int stop, PassingKind kind, Instant planned, Instant actual) {

        /** Where it was seen. */
        public Location location() {
            return run.path.stops().get(stop).location();
        }
    }

    /**
     * Something that made a train later.
     *
     * @param sequence counts the incidents of one train at one location, from 1
     * @param culprit the train that was waited for, if the cause is a late connection
     */
    public record Incident(
            TrainRun run,
            int stop,
            int sequence,
            DelayCode cause,
            int seconds,
            Instant at,
            Optional<TrainUid> culprit) {

        /** Where the time was lost. */
        public Location location() {
            return run.path.stops().get(stop).location();
        }
    }
}
