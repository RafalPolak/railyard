package io.railyard.sim.feed;

import io.railyard.domain.WagonEvent;
import io.railyard.sim.feed.FeedItem.RowChange;
import io.railyard.sim.model.History.Consignment;
import io.railyard.sim.model.History.Wagon;
import io.railyard.sim.model.Network.RailwayUndertaking;
import io.railyard.sim.model.Rng;
import io.railyard.sim.model.World;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * The legacy fleet database: who keeps which wagon, what it can carry, and whether it is in repair. Repairs follow what
 * happens in the yards; the rest is ordinary business.
 */
final class FleetFeed {

    static final String WAGON = "wagon";
    static final String KEEPER = "wagon_keeper";
    static final String MAINTENANCE = "maintenance_status";
    static final String CONSIGNMENT = "consignment";

    private static final double SOLD = 0.03;
    private static final double SOLD_TWICE = 0.2;
    private static final double RERATED = 0.02;
    private static final double SCRAPPED = 0.005;

    private FleetFeed() {}

    /** Everything that is written to the database, in the order in which it happens. */
    static List<RowChange> changes(World world) {
        Rng rng = Rng.of(world.seed(), "fleet-changes");
        Instant start = world.at(0, 0);
        Instant end = world.at(world.days(), 0);
        List<String> keepers = world.network().railwayUndertakings().stream()
                .map(RailwayUndertaking::code)
                .toList();
        List<RowChange> changes = new ArrayList<>();
        for (Wagon wagon : world.history().fleet()) {
            String number = wagon.number().digits();
            Instant registered = start.minus(Duration.ofDays(30L + rng.below(300)));
            double payload = wagon.type().payloadT();
            changes.add(wagon(number, wagon.type().code(), payload, registered));
            changes.add(period(KEEPER, number, "keeper_code", wagon.keeper(), registered));
            changes.add(period(MAINTENANCE, number, "status", "OK", registered));
            if (rng.chance(SOLD)) {
                Instant sold = start.plus(rng.between(Duration.ZERO, Duration.between(start, end)));
                String buyer = other(keepers, wagon.keeper());
                changes.add(period(KEEPER, number, "keeper_code", buyer, sold));
                if (rng.chance(SOLD_TWICE)) {
                    changes.add(period(KEEPER, number, "keeper_code", other(keepers, buyer), sold.plusSeconds(3600)));
                }
            }
            if (rng.chance(RERATED)) {
                Instant weighed = start.plus(rng.between(Duration.ZERO, Duration.between(start, end)));
                changes.add(wagon(number, wagon.type().code(), payload - 1.5, weighed));
            }
            if (rng.chance(SCRAPPED)) {
                SortedMap<String, String> key = new TreeMap<>();
                key.put("wagon_no", number);
                // After everything else, so that no later change brings the wagon back
                changes.add(new RowChange(WAGON, true, key, end));
            }
        }
        changes.addAll(repairs(world));
        changes.addAll(consignments(world));
        changes.sort(Comparator.comparing(RowChange::availableAt));
        return changes;
    }

    /** From the rip track to the inspection that lets the wagon go. */
    private static List<RowChange> repairs(World world) {
        List<RowChange> changes = new ArrayList<>();
        Set<String> inRepair = new HashSet<>();
        for (WagonEvent event : world.history().wagonEvents()) {
            String number = event.wagon().digits();
            if (event.type() == WagonEvent.Type.BAD_ORDERED && inRepair.add(number)) {
                changes.add(period(MAINTENANCE, number, "status", "IN_REPAIR", event.at()));
            } else if (event.type() == WagonEvent.Type.INSPECTED && inRepair.remove(number)) {
                changes.add(period(MAINTENANCE, number, "status", "OK", event.at()));
            }
        }
        return changes;
    }

    private static List<RowChange> consignments(World world) {
        List<RowChange> changes = new ArrayList<>();
        // Starts where nobody else does, so that two scenarios for different days do not use the same numbers.
        long number = world.start().toEpochDay() * 10_000;
        for (Consignment consignment : world.history().consignments()) {
            SortedMap<String, String> row = new TreeMap<>();
            row.put("consignment_no", "CN" + number++);
            row.put("wagon_no", consignment.wagon().digits());
            row.put("origin_code", consignment.origin().code());
            row.put("destination_code", consignment.destination().code());
            row.put("released_at", consignment.releasedAt().toString());
            changes.add(new RowChange(CONSIGNMENT, false, row, consignment.releasedAt()));
        }
        return changes;
    }

    private static String other(List<String> keepers, String than) {
        return keepers.get((keepers.indexOf(than) + 1) % keepers.size());
    }

    private static RowChange wagon(String number, String type, double payload, Instant at) {
        SortedMap<String, String> row = new TreeMap<>();
        row.put("wagon_no", number);
        row.put("type_code", type);
        row.put("payload_t", String.format(Locale.ROOT, "%.1f", payload));
        row.put("changed_at", at.toString());
        return new RowChange(WAGON, false, row, at);
    }

    private static RowChange period(String table, String number, String column, String value, Instant since) {
        SortedMap<String, String> row = new TreeMap<>();
        row.put("wagon_no", number);
        row.put("since", since.toString());
        row.put(column, value);
        return new RowChange(table, false, row, since);
    }
}
