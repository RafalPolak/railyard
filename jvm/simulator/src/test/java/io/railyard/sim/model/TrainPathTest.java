package io.railyard.sim.model;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import org.junit.jupiter.api.Test;

class TrainPathTest {

    private static final Network NETWORK = Network.load();
    private static final LocalDate CLOCKS_GO_FORWARD = LocalDate.of(2026, 3, 29);
    private static final LocalDate CLOCKS_GO_BACK = LocalDate.of(2026, 10, 25);

    private static TrainPath path(String trainNumber) {
        return NETWORK.trainPaths().stream()
                .filter(path -> path.trainNumber().equals(trainNumber))
                .findFirst()
                .orElseThrow();
    }

    private static LocalTime printedArrival(TrainPath path) {
        TrainPath.Stop last = path.stops().getLast();
        return path.printed(last, last.arrival());
    }

    @Test
    void timesPastMidnightWrapAround() {
        // 23:20 + 58.5 min + 71 min
        assertThat(printedArrival(path("60104"))).isEqualTo(LocalTime.of(1, 29, 30));
    }

    @Test
    void arrivalsAreInTheTimeZoneOfTheStop() {
        TrainPath eastbound = path("62000");
        Duration running = Duration.ofSeconds(eastbound.stops().getLast().arrival());
        assertThat(printedArrival(eastbound))
                .isEqualTo(eastbound.departure().plus(running).plusHours(1));
        TrainPath westbound = path("62001");
        assertThat(printedArrival(westbound))
                .isEqualTo(westbound.departure().plus(running).minusHours(1));
    }

    @Test
    void aDepartureInTheSkippedHourLeavesAnHourLater() {
        TrainPath train = path("60101").departingAt(LocalTime.of(2, 30));
        assertThat(train.originDeparture(CLOCKS_GO_FORWARD)).isEqualTo(Instant.parse("2026-03-29T01:30:00Z"));
    }

    @Test
    void aDepartureInTheRepeatedHourMeansTheFirstOne() {
        TrainPath train = path("60101").departingAt(LocalTime.of(2, 30));
        assertThat(train.originDeparture(CLOCKS_GO_BACK)).isEqualTo(Instant.parse("2026-10-25T00:30:00Z"));
    }

    @Test
    void aTrainOnTheMoveDoesNotCareAboutTheClockChange() {
        TrainPath train = path("60104");
        History.TrainRun run = History.TrainRun.of(train, CLOCKS_GO_FORWARD.minusDays(1));
        int last = train.stops().size() - 1;
        assertThat(Duration.between(run.originDeparture(), run.plannedArrival(last)))
                .isEqualTo(Duration.ofSeconds(train.stops().getLast().arrival()));
        assertThat(run.plannedDeparture(0)).isEqualTo(run.originDeparture());
    }
}
