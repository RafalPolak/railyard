package io.railyard.sim.model;

import static java.util.stream.Collectors.groupingBy;
import static org.assertj.core.api.Assertions.assertThat;

import io.railyard.domain.TrainUid;
import io.railyard.domain.WagonEvent;
import io.railyard.domain.WagonEvent.Type;
import io.railyard.domain.WagonNumber;
import io.railyard.sim.model.History.Incident;
import io.railyard.sim.model.History.Passing;
import io.railyard.sim.model.History.PassingKind;
import io.railyard.sim.model.History.TrainRun;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

/** Laws of a rail yard. They hold for every seed; two worlds are enough to notice when one is broken. */
class SimulationTest {

    private static final LocalDate START = LocalDate.of(2026, 3, 27);
    private static final World WORLD = World.simulate(Scenario.load("dst_weekend"), START, 7, 42);
    private static final World STORM = World.simulate(Scenario.load("storm"), START, 7, 42);

    /** What may follow what. */
    private static final Map<Type, Set<Type>> NEXT = Map.of(
            Type.RELEASED, Set.of(Type.ASSEMBLED),
            Type.ASSEMBLED, Set.of(Type.DEPARTED),
            Type.DEPARTED, Set.of(Type.ARRIVED),
            Type.ARRIVED, Set.of(Type.INSPECTED, Type.BAD_ORDERED, Type.DELIVERED),
            Type.BAD_ORDERED, Set.of(Type.INSPECTED),
            Type.INSPECTED, Set.of(Type.HUMPED),
            Type.HUMPED, Set.of(Type.CLASSIFIED),
            Type.CLASSIFIED, Set.of(Type.ASSEMBLED),
            Type.DELIVERED, Set.of(Type.RELEASED));

    @Test
    void everyWagonLivesAConsistentLife() {
        Map<WagonNumber, List<WagonEvent>> lives =
                WORLD.history().wagonEvents().stream().collect(groupingBy(WagonEvent::wagon));
        assertThat(lives).hasSizeGreaterThan(1400);
        lives.forEach((wagon, life) -> {
            assertThat(life.getFirst().type()).isEqualTo(Type.RELEASED);
            for (int i = 1; i < life.size(); i++) {
                WagonEvent before = life.get(i - 1);
                WagonEvent after = life.get(i);
                assertThat(NEXT.get(before.type()))
                        .as(wagon + " after " + before)
                        .contains(after.type());
                assertThat(after.at()).isAfterOrEqualTo(before.at());
                if (before.type() == Type.DEPARTED) {
                    assertThat(after.onTrain()).isEqualTo(before.onTrain());
                    assertThat(after.location()).isNotEqualTo(before.location());
                } else {
                    assertThat(after.location()).isEqualTo(before.location());
                }
            }
        });
    }

    @Test
    void allKindsOfEventsHappen() {
        assertThat(WORLD.history().wagonEvents()).extracting(WagonEvent::type).contains(Type.values());
    }

    @Test
    void nothingHappensOutsideTheSimulatedPeriod() {
        Instant from = WORLD.at(0, 0);
        Instant to = WORLD.at(7, 0);
        assertThat(WORLD.history().wagonEvents())
                .allSatisfy(event -> assertThat(event.at()).isBetween(from, to));
        assertThat(WORLD.history().passings())
                .allSatisfy(passing -> assertThat(passing.actual()).isBetween(from, to));
    }

    @Test
    void noTrainIsLongerThanAllowed() {
        Map<TrainUid, Long> lengths = WORLD.history().wagonEvents().stream()
                .filter(event -> event.type() == Type.DEPARTED)
                .collect(groupingBy(event -> event.onTrain().orElseThrow(), java.util.stream.Collectors.counting()));
        assertThat(lengths.values())
                .allSatisfy(length -> assertThat(length).isBetween(1L, 40L))
                .contains(40L);
    }

    @Test
    void theHumpNeverWorksFasterThanItsRate() {
        Map<Integer, Instant> last = new TreeMap<>();
        WORLD.history().wagonEvents().stream()
                .filter(event -> event.type() == Type.HUMPED)
                .forEach(event -> {
                    Network.Location yard = WORLD.network().location(event.location());
                    Instant previous = last.put(yard.id(), event.at());
                    if (previous != null) {
                        assertThat(Duration.between(previous, event.at()))
                                .isGreaterThanOrEqualTo(Duration.ofSeconds(3600 / yard.humpPerHour()));
                    }
                });
        assertThat(last).hasSize(3);
    }

    @Test
    void moreVolumeMeansMoreWagonsOnTheSameTrains() {
        World usual = World.simulate(Scenario.load("dst_weekend"), START, 2, 42);
        World more = World.simulate(Scenario.load("dst_weekend"), START, 2, 42, 4);
        assertThat(more.history().fleet())
                .hasSize(4 * usual.history().fleet().size())
                .extracting(History.Wagon::number)
                .doesNotHaveDuplicates();
        assertThat(more.history().wagonEvents().size())
                .isBetween(
                        3 * usual.history().wagonEvents().size(),
                        5 * usual.history().wagonEvents().size());
        assertThat(more.history().runs())
                .extracting(TrainRun::uid)
                .isEqualTo(usual.history().runs().stream().map(TrainRun::uid).toList());
    }

    @Test
    void trainsNeverRunEarlyAndPassTheirStopsInOrder() {
        assertThat(WORLD.history().passings())
                .allSatisfy(passing -> assertThat(passing.actual()).isAfterOrEqualTo(passing.planned()));
        WORLD.history().passings().stream()
                .collect(groupingBy(passing -> passing.run().uid()))
                .values()
                .forEach(train -> assertThat(train)
                        .isSortedAccordingTo(java.util.Comparator.comparing(Passing::stop)
                                .thenComparing(p -> p.kind() == PassingKind.DEPARTURE)));
    }

    @Test
    void someTrainsAreTakenOffAndCarryNothing() {
        Set<TrainUid> cancelled = WORLD.history().passings().stream()
                .filter(passing -> passing.kind() == PassingKind.CANCELLED)
                .map(passing -> passing.run().uid())
                .collect(java.util.stream.Collectors.toSet());
        assertThat(cancelled).isNotEmpty();
        assertThat(WORLD.history().wagonEvents())
                .noneMatch(event -> event.onTrain().filter(cancelled::contains).isPresent());
    }

    @Test
    void everyDelayHasACause() {
        Map<TrainUid, List<Incident>> causes = STORM.history().incidents().stream()
                .collect(groupingBy(incident -> incident.run().uid()));
        assertThat(STORM.history().passings())
                .filteredOn(passing -> passing.actual().isAfter(passing.planned()))
                .isNotEmpty()
                .allSatisfy(passing -> assertThat(causes.get(passing.run().uid()).stream()
                                .filter(incident -> incident.stop() <= passing.stop())
                                .mapToInt(Incident::seconds)
                                .sum())
                        .isGreaterThanOrEqualTo((int) Duration.between(passing.planned(), passing.actual())
                                .toSeconds()));
    }

    @Test
    void lateConnectionsSpreadDelayFromOneTrainToAnother() {
        List<Incident> knockOns = STORM.history().incidents().stream()
                .filter(incident -> incident.cause().code().equals("91"))
                .toList();
        assertThat(knockOns).isNotEmpty().allSatisfy(incident -> {
            assertThat(incident.culprit())
                    .isPresent()
                    .get()
                    .isNotEqualTo(incident.run().uid());
            assertThat(incident.seconds()).isBetween(1, 45 * 60);
            assertThat(incident.location().kind()).isEqualTo(Network.Kind.YARD);
        });
        assertThat(STORM.history().incidents())
                .filteredOn(incident -> !incident.cause().code().equals("91"))
                .allSatisfy(incident -> assertThat(incident.culprit()).isEmpty());
    }

    @Test
    void aStormMakesTrainsLater() {
        assertThat(primaryDelaySeconds(STORM)).isGreaterThan(primaryDelaySeconds(WORLD) * 5 / 4);
    }

    private static long primaryDelaySeconds(World world) {
        return world.history().incidents().stream()
                .filter(incident -> incident.culprit().isEmpty())
                .mapToLong(Incident::seconds)
                .sum();
    }
}
