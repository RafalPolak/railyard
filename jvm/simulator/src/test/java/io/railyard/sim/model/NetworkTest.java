package io.railyard.sim.model;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.railyard.domain.LocationCode;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalTime;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

class NetworkTest {

    private static final Network NETWORK = Network.load();

    @Test
    void everyTerminalCanReachEveryOther() {
        List<Integer> terminals = NETWORK.locations(Network.Kind.TERMINAL).stream()
                .map(Network.Location::id)
                .toList();
        assertThat(terminals)
                .hasSize(6)
                .allSatisfy(from -> assertThat(NETWORK.nextHops().get(from).keySet())
                        .containsAll(terminals.stream()
                                .filter(to -> !to.equals(from))
                                .toList()));
    }

    @Test
    void wagonsChangeTrainsAtTheYardsInBetween() {
        // Porthaven (4) - Northgate Yard (1) - Eastfield Yard (2) - Stara Wólka Yard (3) - Dębowa (9)
        assertThat(NETWORK.nextHops().get(4)).containsEntry(9, 1);
        assertThat(NETWORK.nextHops().get(1)).containsEntry(9, 2);
        assertThat(NETWORK.nextHops().get(2)).containsEntry(9, 3);
        assertThat(NETWORK.nextHops().get(3)).containsEntry(9, 9);
    }

    @Test
    void unknownPlacesAndCodesAreErrors() {
        assertThatThrownBy(() -> NETWORK.location(99)).hasMessage("no location 99");
        assertThatThrownBy(() -> NETWORK.location(LocationCode.parse("XX00000")))
                .hasMessage("no location XX00000");
        assertThatThrownBy(() -> NETWORK.delayCode("00")).hasMessage("no delay code 00");
    }

    @Test
    void aServiceNeedsTracks() {
        Network broken = new Network(
                NETWORK.timezone(),
                NETWORK.railwayUndertakings(),
                NETWORK.locations(),
                List.of(),
                List.of(new Network.Service(1000, "RA", List.of(4, 1), List.of(LocalTime.NOON), "1111111")),
                NETWORK.wagonTypes(),
                NETWORK.delayCodes(),
                NETWORK.fleet());
        assertThatThrownBy(broken::trainPaths).hasMessage("no link between 4 and 1");
    }

    @Test
    void everyScenarioFileIsKnownAndLoads() throws IOException {
        try (Stream<Path> files = Files.list(Path.of("../../sim/scenarios"))) {
            assertThat(files.map(file -> file.getFileName().toString().replace(".yaml", "")))
                    .containsExactlyInAnyOrderElementsOf(Scenario.NAMES);
        }
        assertThat(Scenario.NAMES)
                .allSatisfy(name -> assertThat(Scenario.load(name).name()).isEqualTo(name));
        assertThatThrownBy(() -> Scenario.load("../network")).hasMessageContaining("unknown scenario");
    }

    @Test
    void weatherIsLocalAndTemporary() {
        Scenario storm = Scenario.load("storm");
        assertThat(storm.delayFactor(3, Duration.ofHours(41))).isEqualTo(1);
        assertThat(storm.delayFactor(3, Duration.ofHours(42))).isEqualTo(6);
        assertThat(storm.delayFactor(3, Duration.ofHours(66))).isEqualTo(1);
        assertThat(storm.delayFactor(4, Duration.ofHours(50))).isEqualTo(1);
    }
}
