package io.railyard.sim.model;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;

/** A finished simulation. The same scenario, dates and seed always give the same world. */
public record World(
        Network network,
        Scenario scenario,
        LocalDate start,
        int days,
        long seed,
        Timetable timetable,
        History history) {

    /** With the usual number of wagons. */
    public static World simulate(Scenario scenario, LocalDate start, int days, long seed) {
        return simulate(scenario, start, days, seed, 1);
    }

    /** @param volume how many times the usual number of wagons */
    public static World simulate(Scenario scenario, LocalDate start, int days, long seed, int volume) {
        Network network = Network.load().times(volume);
        Timetable timetable = Timetable.plan(network, start, days, seed);
        History history = Simulation.run(network, timetable, scenario, start, days, seed);
        return new World(network, scenario, start, days, seed, timetable, history);
    }

    /** A point in time on the infrastructure manager's clock: day 0 is the start date. */
    public Instant at(int day, int hour) {
        return start.plusDays(day).atTime(hour, 0).atZone(network.timezone()).toInstant();
    }

    /** Scenario files count hours from the start. */
    public Instant hour(int hours) {
        return at(0, 0).plus(Duration.ofHours(hours));
    }
}
