package io.railyard.sim.feed;

import io.railyard.domain.TrainUid;
import io.railyard.domain.WagonEvent;
import io.railyard.domain.WagonNumber;
import io.railyard.sim.model.History;
import io.railyard.sim.model.Network;
import io.railyard.sim.model.Network.Kind;
import io.railyard.sim.model.Network.Location;
import io.railyard.sim.model.World;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** The right answers, as CSV files. Only end-to-end tests read them; a pipeline that did would be cheating. */
final class Truth {

    private Truth() {}

    /** File name to content. */
    static Map<String, byte[]> files(World world, List<Faults.Injected> faults, List<FeedItem.RowChange> fleet) {
        Map<String, Csv> files = new TreeMap<>();
        files.put("wagon_events.csv", wagonEvents(world));
        files.put("yard_visits.csv", yardVisits(world));
        files.put("consignments.csv", consignments(world));
        files.put("trains.csv", trains(world.history()));
        files.put("train_running.csv", trainRunning(world.history()));
        files.put("delay_incidents.csv", delays(world.history()));
        files.put("fleet.csv", fleet(fleet));
        Csv injected = new Csv(",", "\n", "fault", "target", "subject");
        faults.forEach(fault -> injected.row(fault.fault(), fault.target(), fault.subject()));
        files.put("faults.csv", injected);

        Map<String, byte[]> content = new TreeMap<>();
        files.forEach((name, csv) -> content.put(name, csv.bytes(StandardCharsets.UTF_8)));
        return content;
    }

    private static Csv wagonEvents(World world) {
        Csv csv = new Csv(",", "\n", "wagon_no", "event_type", "location_id", "event_ts", "train_uid", "track");
        for (WagonEvent event : world.history().wagonEvents()) {
            csv.row(
                    event.wagon().digits(),
                    event.type(),
                    world.network().location(event.location()).id(),
                    event.at(),
                    event.onTrain().map(TrainUid::toString).orElse(""),
                    event instanceof WagonEvent.Classified classified ? classified.track() : "");
        }
        return csv;
    }

    /** From the customer to the destination. A wagon that is still on its way at the end has not arrived. */
    private static Csv consignments(World world) {
        Map<String, Instant> arrivals = new TreeMap<>();
        Map<String, List<History.Consignment>> journeys = new TreeMap<>();
        for (History.Consignment consignment : world.history().consignments()) {
            journeys.computeIfAbsent(consignment.wagon().digits(), wagon -> new ArrayList<>())
                    .add(consignment);
        }
        for (WagonEvent event : world.history().wagonEvents()) {
            if (event.type() != WagonEvent.Type.ARRIVED) {
                continue;
            }
            int here = world.network().location(event.location()).id();
            // Wagons travel one journey after the other, so it is the last one that had begun by then.
            journeys.get(event.wagon().digits()).stream()
                    .filter(journey -> journey.releasedAt().isBefore(event.at()))
                    .reduce((earlier, later) -> later)
                    .filter(journey -> journey.destination().id() == here)
                    .ifPresent(journey ->
                            arrivals.putIfAbsent(journey.wagon().digits() + journey.releasedAt(), event.at()));
        }
        Csv csv = new Csv(
                ",", "\n", "wagon_no", "origin_location_id", "destination_location_id", "released_at", "arrived_at");
        for (History.Consignment consignment : world.history().consignments()) {
            String wagon = consignment.wagon().digits();
            Instant arrived = arrivals.get(wagon + consignment.releasedAt());
            csv.row(
                    wagon,
                    consignment.origin().id(),
                    consignment.destination().id(),
                    consignment.releasedAt(),
                    arrived == null ? "" : arrived);
        }
        return csv;
    }

    /** From arrival to departure. A wagon that is still there at the end has no departure. */
    private static Csv yardVisits(World world) {
        /** Filled in while the events pass by. */
        final class Visit {
            private final WagonNumber wagon;
            private final int yard;
            private final Instant arrived;
            private String departed = "";
            private String dwell = "";
            private boolean badOrdered;

            private Visit(WagonNumber wagon, int yard, Instant arrived) {
                this.wagon = wagon;
                this.yard = yard;
                this.arrived = arrived;
            }
        }
        Network network = world.network();
        List<Visit> visits = new ArrayList<>();
        Map<String, Visit> open = new TreeMap<>();
        for (WagonEvent event : world.history().wagonEvents()) {
            Location location = network.location(event.location());
            if (location.kind() != Kind.YARD) {
                continue;
            }
            String wagon = event.wagon().digits();
            switch (event.type()) {
                case ARRIVED -> {
                    Visit visit = new Visit(event.wagon(), location.id(), event.at());
                    visits.add(visit);
                    open.put(wagon, visit);
                }
                case BAD_ORDERED -> open.get(wagon).badOrdered = true;
                case DEPARTED -> {
                    Visit visit = open.remove(wagon);
                    visit.departed = event.at().toString();
                    visit.dwell = Long.toString(
                            Duration.between(visit.arrived, event.at()).toSeconds());
                }
                default -> {
                    // Neither starts nor ends a visit
                }
            }
        }
        Csv csv = new Csv(",", "\n", "wagon_no", "location_id", "arrived_at", "departed_at", "dwell_s", "bad_order");
        visits.forEach(visit -> csv.row(
                visit.wagon.digits(), visit.yard, visit.arrived, visit.departed, visit.dwell, visit.badOrdered));
        return csv;
    }

    /**
     * What is true about each wagon at the end. {@code deleted} wagons have disappeared from the database. How often the
     * keeper and the status changed can be counted, because their rows stay; the rest is overwritten in place.
     */
    private static Csv fleet(List<FeedItem.RowChange> changes) {
        Map<String, Map<String, String>> state = new TreeMap<>();
        Map<String, Integer> periods = new TreeMap<>();
        for (FeedItem.RowChange row : changes) {
            String wagon = row.values().get("wagon_no");
            Map<String, String> known = state.computeIfAbsent(wagon, key -> new TreeMap<>());
            if (row.deletion()) {
                known.put("deleted", "true");
            } else {
                known.putAll(row.values());
                periods.merge(wagon + row.table(), 1, Integer::sum);
            }
        }
        Csv csv = new Csv(
                ",",
                "\n",
                "wagon_no",
                "type_code",
                "payload_t",
                "keeper_code",
                "status",
                "keepers",
                "statuses",
                "deleted");
        state.forEach((wagon, known) -> csv.row(
                wagon,
                known.get("type_code"),
                known.get("payload_t"),
                known.get("keeper_code"),
                known.get("status"),
                periods.get(wagon + FleetFeed.KEEPER),
                periods.get(wagon + FleetFeed.MAINTENANCE),
                known.getOrDefault("deleted", "false")));
        return csv;
    }

    private static Csv trains(History history) {
        Csv csv = new Csv(
                ",", "\n", "train_uid", "ru_code", "origin_location_id", "terminus_location_id", "planned_departure");
        history.runs()
                .forEach(run -> csv.row(
                        run.uid(),
                        run.path().ru(),
                        run.path().origin().id(),
                        run.path().terminus().id(),
                        run.originDeparture()));
        return csv;
    }

    private static Csv trainRunning(History history) {
        Csv csv = new Csv(
                ",", "\n", "train_uid", "stop_seq", "location_id", "event_type", "planned_ts", "actual_ts", "delay_s");
        history.passings()
                .forEach(passing -> csv.row(
                        passing.run().uid(),
                        passing.stop() + 1,
                        passing.location().id(),
                        passing.kind(),
                        passing.planned(),
                        passing.actual(),
                        Duration.between(passing.planned(), passing.actual()).toSeconds()));
        return csv;
    }

    private static Csv delays(History history) {
        Csv csv = new Csv(
                ",",
                "\n",
                "train_uid",
                "location_id",
                "cause_seq",
                "cause_code",
                "responsible_party",
                "seconds",
                "culprit_train_uid");
        history.incidents()
                .forEach(incident -> csv.row(
                        incident.run().uid(),
                        incident.location().id(),
                        incident.sequence(),
                        incident.cause().code(),
                        incident.cause().party(),
                        incident.seconds(),
                        incident.culprit().map(TrainUid::toString).orElse("")));
        return csv;
    }
}
