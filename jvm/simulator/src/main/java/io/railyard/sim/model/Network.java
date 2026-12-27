package io.railyard.sim.model;

import io.railyard.domain.LocationCode;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** The static world, as written in {@code sim/network.yaml}. */
public record Network(
        ZoneId timezone,
        List<RailwayUndertaking> railwayUndertakings,
        List<Location> locations,
        List<Link> links,
        List<Service> services,
        List<WagonType> wagonTypes,
        List<DelayCode> delayCodes,
        Fleet fleet) {

    /** What a place is for. Wagons change trains in yards, and begin and end their journeys in terminals. */
    public enum Kind {
        YARD,
        TERMINAL,
        BORDER,
        JUNCTION
    }

    /** A company that runs trains and keeps wagons. */
    public record RailwayUndertaking(String code, String name, String country) {}

    /**
     * A place on the network. Three code systems name it: TAF ({@code code}), TIPLOC and the one of partner B.
     *
     * @param humpPerHour how many wagons the hump sorts in an hour; yards only
     * @param haltMinutes how long every passing train has to stop here
     */
    public record Location(
            int id,
            String code,
            String tiploc,
            String localCode,
            String name,
            String localName,
            Kind kind,
            ZoneId timezone,
            double latitude,
            double longitude,
            int tracks,
            int humpPerHour,
            int haltMinutes,
            List<String> reporters) {

        /** The TAF code in two parts. */
        public LocationCode locationCode() {
            return LocationCode.parse(code);
        }

        private Location times(int volume) {
            return new Location(
                    id,
                    code,
                    tiploc,
                    localCode,
                    name,
                    localName,
                    kind,
                    timezone,
                    latitude,
                    longitude,
                    tracks,
                    humpPerHour * volume,
                    haltMinutes,
                    reporters);
        }
    }

    /** A line between two places, for both directions, and how long a train needs for it. */
    public record Link(int from, int to, double minutes) {

        /** In either direction. */
        boolean joins(int one, int other) {
            return from == one && to == other || from == other && to == one;
        }
    }

    /**
     * Trains on the same route. Each departure gets a number of its own, counting up from {@code number} in steps of two.
     *
     * @param days Monday to Sunday, {@code 1} = runs
     */
    public record Service(int number, String ru, List<Integer> route, List<LocalTime> departures, String days) {}

    /**
     * A kind of wagon.
     *
     * @param series the four digits of the wagon number that tell the kind
     * @param share how many of the fleet are of this kind, in relation to the others
     */
    public record WagonType(
            String code, String description, String series, double tareT, double payloadT, double lengthM, int share) {}

    /**
     * A cause of delay.
     *
     * @param weight how often it strikes, in relation to the others. 0 = only as a consequence of something else
     * @param weather whether bad weather makes it more likely
     */
    public record DelayCode(
            String code, String description, String party, int weight, int medianMinutes, boolean weather) {}

    /** How many wagons there are, within how many hours they appear, and how many fit on a train. */
    public record Fleet(int wagons, int firstReleaseHours, int trainCapacity) {}

    /** The network as it is configured. */
    public static Network load() {
        return Config.YAML.convertValue(Config.read("network.yaml"), Network.class);
    }

    /**
     * The same network with {@code volume} times the wagons. Trains get longer and humps faster to match. So everything
     * happens as it usually would, only more of it: this is for load tests, not for realism.
     */
    Network times(int volume) {
        return new Network(
                timezone,
                railwayUndertakings,
                locations.stream().map(location -> location.times(volume)).toList(),
                links,
                services,
                wagonTypes,
                delayCodes,
                new Fleet(fleet.wagons * volume, fleet.firstReleaseHours, fleet.trainCapacity * volume));
    }

    /** By our own number. */
    public Location location(int id) {
        return locations.stream()
                .filter(location -> location.id == id)
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("no location " + id));
    }

    /** By its TAF code. */
    public Location location(LocationCode code) {
        return locations.stream()
                .filter(location -> location.code.equals(code.toString()))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("no location " + code));
    }

    /** All places of a kind. */
    public List<Location> locations(Kind kind) {
        return locations.stream().filter(location -> location.kind == kind).toList();
    }

    /** The cause with this code. */
    public DelayCode delayCode(String code) {
        return delayCodes.stream()
                .filter(delay -> delay.code.equals(code))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("no delay code " + code));
    }

    /** One path per service and departure: the permanent timetable. */
    public List<TrainPath> trainPaths() {
        List<TrainPath> paths = new ArrayList<>();
        for (Service service : services) {
            List<TrainPath.Stop> stops = stops(service.route);
            for (int i = 0; i < service.departures.size(); i++) {
                String number = Integer.toString(service.number + 2 * i);
                paths.add(new TrainPath(
                        "R" + number, number, service.ru, service.days, service.departures.get(i), stops));
            }
        }
        return paths;
    }

    private List<TrainPath.Stop> stops(List<Integer> route) {
        List<TrainPath.Stop> stops = new ArrayList<>();
        stops.add(new TrainPath.Stop(location(route.getFirst()), 0, 0));
        for (int i = 1; i < route.size(); i++) {
            Location here = location(route.get(i));
            int arrival = stops.getLast().departure() + runningSeconds(route.get(i - 1), here.id);
            stops.add(new TrainPath.Stop(here, arrival, arrival + 60 * here.haltMinutes));
        }
        return List.copyOf(stops);
    }

    private int runningSeconds(int from, int to) {
        return links.stream()
                .filter(link -> link.joins(from, to))
                .mapToInt(link -> (int) (60 * link.minutes))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("no link between " + from + " and " + to));
    }

    /**
     * Where a wagon goes next: {@code from -> destination -> next}, with as few trains as possible. This is the
     * marshalling plan of the network; it knows services, not single trains.
     */
    public Map<Integer, Map<Integer, Integer>> nextHops() {
        Map<Integer, Map<Integer, Integer>> plan = new TreeMap<>();
        for (Location start : locations) {
            Map<Integer, Integer> firstHop = new TreeMap<>();
            Deque<Integer> frontier = new ArrayDeque<>(List.of(start.id));
            while (!frontier.isEmpty()) {
                int here = frontier.poll();
                for (Service service : services) {
                    int next = service.route.getLast();
                    if (service.route.getFirst() == here && next != start.id && !firstHop.containsKey(next)) {
                        firstHop.put(next, here == start.id ? next : firstHop.get(here));
                        frontier.add(next);
                    }
                }
            }
            plan.put(start.id, firstHop);
        }
        return plan;
    }
}
