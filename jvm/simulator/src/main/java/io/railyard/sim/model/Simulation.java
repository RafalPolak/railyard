package io.railyard.sim.model;

import io.railyard.domain.LocationCode;
import io.railyard.domain.TrainUid;
import io.railyard.domain.WagonEvent;
import io.railyard.domain.WagonNumber;
import io.railyard.sim.model.History.Consignment;
import io.railyard.sim.model.History.Incident;
import io.railyard.sim.model.History.Passing;
import io.railyard.sim.model.History.PassingKind;
import io.railyard.sim.model.History.TrainRun;
import io.railyard.sim.model.History.Wagon;
import io.railyard.sim.model.Network.DelayCode;
import io.railyard.sim.model.Network.Kind;
import io.railyard.sim.model.Network.Location;
import io.railyard.sim.model.Network.WagonType;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.TreeMap;
import java.util.function.Predicate;

/**
 * Discrete-event simulation of wagonload traffic: a clock that jumps from one scheduled action to the next.
 *
 * <p>A wagon goes terminal → yard → … → terminal. In a yard it is inspected, pushed over the hump (which sorts a fixed
 * number of wagons per hour), and waits on a classification track for the next train to its next stop. If its train
 * came in late it misses that connection, unless enough wagons share its fate: then the outbound train waits, and the
 * delay spreads.
 *
 * <p>The world is empty at the start and wagons enter one by one, so every wagon's story is complete from its first
 * event. Whatever would happen after the end is not part of the history.
 */
final class Simulation {

    private static final Duration YARD_CUTOFF = Duration.ofMinutes(60);
    private static final Duration TERMINAL_CUTOFF = Duration.ofMinutes(30);
    private static final Duration COUPLING = Duration.ofMinutes(10);
    private static final Duration LONGEST_HOLD = Duration.ofMinutes(45);
    private static final Duration LATE = Duration.ofMinutes(10);
    private static final int WAGONS_WORTH_WAITING_FOR = 4;
    private static final double DELAY_PER_LEG = 0.09;
    private static final double SLACK = 0.05;
    private static final double TAKEN_OFF_ON_THE_DAY = 0.01;
    private static final double BAD_ORDER = 0.005;
    private static final String LATE_CONNECTION = "91";

    /** Something that will happen. The order decides between actions at the same moment, so that every run is alike. */
    private record Action(Instant at, long order, Runnable effect) {}

    /** A wagon on its way. */
    private static final class Trip {
        private final WagonNumber wagon;
        private Location destination;
        private Instant ready;
        private TrainUid lateInbound;

        private Trip(WagonNumber wagon) {
            this.wagon = wagon;
        }
    }

    private final Network network;
    private final Scenario scenario;
    private final Instant start;
    private final Instant end;
    private final Map<Integer, Map<Integer, Integer>> nextHops;
    private final Rng wagonDraws;
    private final Rng trainDraws;

    private final PriorityQueue<Action> agenda =
            new PriorityQueue<>(Comparator.comparing(Action::at).thenComparing(Action::order));
    private long scheduled;
    private Instant now;

    private final Map<Integer, Instant> humpFreeAt = new HashMap<>();
    private final Map<List<Integer>, List<Trip>> waiting = new HashMap<>();

    private final List<Wagon> fleet = new ArrayList<>();
    private final List<TrainRun> runs = new ArrayList<>();
    private final List<Passing> passings = new ArrayList<>();
    private final List<Incident> incidents = new ArrayList<>();
    private final List<WagonEvent> wagonEvents = new ArrayList<>();
    private final List<Consignment> consignments = new ArrayList<>();

    private Simulation(Network network, Scenario scenario, Instant start, Instant end, long seed) {
        this.network = network;
        this.scenario = scenario;
        this.start = start;
        this.end = end;
        this.now = start;
        this.nextHops = network.nextHops();
        this.wagonDraws = Rng.of(seed, "wagons");
        this.trainDraws = Rng.of(seed, "trains");
    }

    /** Plays the whole time and returns what has happened. */
    static History run(Network network, Timetable timetable, Scenario scenario, LocalDate start, int days, long seed) {
        Instant from = start.atStartOfDay(network.timezone()).toInstant();
        Instant to = start.plusDays(days).atStartOfDay(network.timezone()).toInstant();
        Simulation simulation = new Simulation(network, scenario, from, to, seed);
        simulation.releaseFleet(Rng.of(seed, "fleet"));
        for (int day = 0; day < days; day++) {
            LocalDate date = start.plusDays(day);
            timetable.effective(date).forEach(path -> simulation.plan(TrainRun.of(path, date)));
        }
        return simulation.play();
    }

    private void releaseFleet(Rng rng) {
        Map<String, Integer> serials = new TreeMap<>();
        Duration releaseWindow = Duration.ofHours(network.fleet().firstReleaseHours());
        for (int i = 0; i < network.fleet().wagons(); i++) {
            WagonType type = rng.pick(network.wagonTypes(), WagonType::share);
            int serial = serials.merge(type.series(), 1, Integer::sum);
            // More than 999 wagons of a series continue under the next interoperability code: 31, 32, ...
            String first11 = "%d04%s%03d".formatted(31 + serial / 1000, type.series(), serial % 1000);
            WagonNumber number = new WagonNumber(first11 + WagonNumber.checkDigit(first11));
            fleet.add(new Wagon(
                    number, type, rng.pick(network.railwayUndertakings()).code()));
            Location terminal = rng.pick(network.locations(Kind.TERMINAL));
            at(start.plus(rng.between(Duration.ZERO, releaseWindow)), () -> release(new Trip(number), terminal));
        }
    }

    private void plan(TrainRun run) {
        runs.add(run);
        Duration cutoff = run.path().origin().kind() == Kind.YARD ? YARD_CUTOFF : TERMINAL_CUTOFF;
        at(run.originDeparture().minus(cutoff), () -> assemble(run));
    }

    private History play() {
        while (!agenda.isEmpty()) {
            Action next = agenda.poll();
            now = next.at;
            next.effect.run();
        }
        runs.sort(Comparator.comparing(TrainRun::originDeparture)
                .thenComparing(run -> run.uid().trainNumber()));
        passings.removeIf(passing -> !passing.actual().isBefore(end));
        passings.sort(Comparator.comparing(Passing::actual));
        incidents.removeIf(incident -> !incident.at().isBefore(end));
        incidents.sort(Comparator.comparing(Incident::at));
        return new History(
                List.copyOf(fleet),
                List.copyOf(runs),
                List.copyOf(passings),
                List.copyOf(incidents),
                List.copyOf(wagonEvents),
                List.copyOf(consignments));
    }

    private void at(Instant when, Runnable effect) {
        if (when.isBefore(end)) {
            agenda.add(new Action(when, scheduled++, effect));
        }
    }

    // --- Wagons ------------------------------------------------------------------------------

    private void release(Trip trip, Location terminal) {
        wagonEvents.add(new WagonEvent.Released(trip.wagon, terminal.locationCode(), now));
        trip.destination = wagonDraws.pick(network.locations(Kind.TERMINAL).stream()
                .filter(other -> other.id() != terminal.id())
                .toList());
        trip.lateInbound = null;
        consignments.add(new Consignment(trip.wagon, terminal, trip.destination, now));
        queue(trip, terminal, now.plus(Duration.ofMinutes(20)));
    }

    private void queue(Trip trip, Location here, Instant ready) {
        trip.ready = ready;
        waitingFor(here.id(), nextHops.get(here.id()).get(trip.destination.id()))
                .add(trip);
    }

    private List<Trip> waitingFor(int here, int next) {
        return waiting.computeIfAbsent(List.of(here, next), key -> new ArrayList<>());
    }

    private void arrive(TrainRun run, List<Trip> consist, Duration delay) {
        Location here = run.path().terminus();
        for (Trip trip : consist) {
            wagonEvents.add(new WagonEvent.Arrived(trip.wagon, here.locationCode(), now, run.uid()));
            trip.lateInbound = delay.compareTo(LATE) >= 0 ? run.uid() : null;
            if (here.kind() == Kind.YARD) {
                at(now.plus(wagonDraws.around(Duration.ofMinutes(45), 0.35)), () -> inspect(trip, here));
            } else {
                Instant delivered = now.plus(wagonDraws.around(Duration.ofMinutes(90), 0.4));
                at(delivered, () -> wagonEvents.add(new WagonEvent.Delivered(trip.wagon, here.locationCode(), now)));
                at(delivered.plus(wagonDraws.around(Duration.ofHours(20), 0.5)), () -> release(trip, here));
            }
        }
    }

    private void inspect(Trip trip, Location yard) {
        if (wagonDraws.chance(BAD_ORDER)) {
            wagonEvents.add(new WagonEvent.BadOrdered(trip.wagon, yard.locationCode(), now));
            Duration repair = wagonDraws.between(Duration.ofDays(1), Duration.ofDays(3));
            at(now.plus(repair), () -> hump(trip, yard));
        } else {
            hump(trip, yard);
        }
    }

    private void hump(Trip trip, Location yard) {
        LocationCode code = yard.locationCode();
        wagonEvents.add(new WagonEvent.Inspected(trip.wagon, code, now));
        Instant free = humpFreeAt.getOrDefault(yard.id(), now);
        Instant humped = (free.isAfter(now) ? free : now).plusSeconds(3600 / yard.humpPerHour());
        humpFreeAt.put(yard.id(), humped);
        at(humped, () -> wagonEvents.add(new WagonEvent.Humped(trip.wagon, code, now)));

        // Each next stop has its own group of tracks; wagons spread over the group.
        List<Integer> blocks =
                nextHops.get(yard.id()).values().stream().distinct().sorted().toList();
        int next = nextHops.get(yard.id()).get(trip.destination.id());
        int tracksPerBlock = yard.tracks() / blocks.size();
        int track = 1 + blocks.indexOf(next) * tracksPerBlock + wagonDraws.below(tracksPerBlock);
        Instant classified = humped.plus(wagonDraws.between(Duration.ofMinutes(1), Duration.ofMinutes(4)));
        at(classified, () -> wagonEvents.add(new WagonEvent.Classified(trip.wagon, code, now, track)));
        queue(trip, yard, classified);
    }

    // --- Trains ------------------------------------------------------------------------------

    /** At the cut-off everything that is ready gets coupled. The rest has missed the train. */
    private void assemble(TrainRun run) {
        if (trainDraws.chance(TAKEN_OFF_ON_THE_DAY)) {
            passings.add(new Passing(run, 0, PassingKind.CANCELLED, run.originDeparture(), run.originDeparture()));
            return;
        }
        Instant cutoff = now;
        List<Trip> consist = new ArrayList<>();
        couple(run, consist, trip -> !trip.ready.isAfter(cutoff), cutoff);
        at(run.originDeparture(), () -> depart(run, consist));
    }

    private void couple(TrainRun run, List<Trip> consist, Predicate<Trip> which, Instant when) {
        List<Trip> block =
                waitingFor(run.path().origin().id(), run.path().terminus().id());
        List<Trip> chosen = block.stream()
                .filter(which)
                .sorted(Comparator.comparing(trip -> trip.ready))
                .limit(network.fleet().trainCapacity() - consist.size())
                .toList();
        block.removeAll(chosen);
        consist.addAll(chosen);
        LocationCode here = run.path().origin().locationCode();
        for (Trip trip : chosen) {
            at(when, () -> wagonEvents.add(new WagonEvent.Assembled(trip.wagon, here, now, run.uid())));
        }
    }

    private void depart(TrainRun run, List<Trip> consist) {
        List<Incident> origin = new ArrayList<>();
        holdForLateConnections(run, consist).ifPresent(origin::add);
        disruption(run, 0, run.originDeparture(), origin.size() + 1).ifPresent(origin::add);
        incidents.addAll(origin);

        int delay = origin.stream().mapToInt(Incident::seconds).sum();
        Instant left = pass(run, 0, PassingKind.DEPARTURE, run.originDeparture(), delay);
        LocationCode here = run.path().origin().locationCode();
        for (Trip trip : consist) {
            at(left, () -> wagonEvents.add(new WagonEvent.Departed(trip.wagon, here, now, run.uid())));
        }

        List<TrainPath.Stop> stops = run.path().stops();
        int last = stops.size() - 1;
        for (int i = 1; i <= last; i++) {
            int running = stops.get(i).arrival() - stops.get(i - 1).departure();
            delay -= Math.min(delay, (int) (SLACK * running));
            Instant due = run.plannedArrival(i).plusSeconds(delay);
            Optional<Incident> trouble = disruption(run, i, due, 1);
            trouble.ifPresent(incidents::add);
            delay += trouble.map(Incident::seconds).orElse(0);
            boolean stopping =
                    i == last || stops.get(i).arrival() < stops.get(i).departure();
            pass(run, i, stopping ? PassingKind.ARRIVAL : PassingKind.PASS, run.plannedArrival(i), delay);
            if (stopping && i < last) {
                pass(run, i, PassingKind.DEPARTURE, run.plannedDeparture(i), delay);
            }
        }
        Duration finalDelay = Duration.ofSeconds(delay);
        at(run.plannedArrival(last).plus(finalDelay), () -> arrive(run, consist, finalDelay));
    }

    private Instant pass(TrainRun run, int stop, PassingKind kind, Instant planned, int delay) {
        Instant actual = planned.plusSeconds(delay);
        passings.add(new Passing(run, stop, kind, planned, actual));
        return actual;
    }

    /** The knock-on effect: a train waits when enough wagons from late trains are nearly ready for it. */
    private Optional<Incident> holdForLateConnections(TrainRun run, List<Trip> consist) {
        Instant latest = now.plus(LONGEST_HOLD).minus(COUPLING);
        Predicate<Trip> nearlyReady = trip -> trip.lateInbound != null && !trip.ready.isAfter(latest);
        List<Trip> block =
                waitingFor(run.path().origin().id(), run.path().terminus().id());
        List<Trip> late = block.stream()
                .filter(nearlyReady)
                .sorted(Comparator.comparing(trip -> trip.ready))
                .limit(network.fleet().trainCapacity() - consist.size())
                .toList();
        if (late.size() < WAGONS_WORTH_WAITING_FOR) {
            return Optional.empty();
        }
        TrainUid culprit = late.getLast().lateInbound;
        Instant lastReady = late.getLast().ready.isAfter(now) ? late.getLast().ready : now;
        couple(run, consist, nearlyReady, lastReady);
        int hold = (int) Duration.between(now, lastReady.plus(COUPLING)).toSeconds();
        return Optional.of(
                new Incident(run, 0, 1, network.delayCode(LATE_CONNECTION), hold, now, Optional.of(culprit)));
    }

    /** A primary delay, or nothing on most days. Bad weather makes it likelier and changes the usual suspects. */
    private Optional<Incident> disruption(TrainRun run, int stop, Instant when, int sequence) {
        int here = run.path().stops().get(stop).location().id();
        double factor = scenario.delayFactor(here, Duration.between(start, when));
        if (!trainDraws.chance(DELAY_PER_LEG * factor)) {
            return Optional.empty();
        }
        DelayCode cause =
                trainDraws.pick(network.delayCodes(), code -> code.weather() ? code.weight() * factor : code.weight());
        Duration length = trainDraws.around(Duration.ofMinutes(cause.medianMinutes()), 0.7);
        return Optional.of(new Incident(run, stop, sequence, cause, (int) length.toSeconds(), when, Optional.empty()));
    }
}
