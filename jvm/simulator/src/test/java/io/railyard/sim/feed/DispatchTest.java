package io.railyard.sim.feed;

import static io.railyard.sim.feed.Samples.CLEAN;
import static io.railyard.sim.feed.Samples.HARSH;
import static io.railyard.sim.feed.Samples.START;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.railyard.contracts.Contract;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class DispatchTest {

    private static String contractOf(FeedItem item) {
        return switch (item) {
            case FeedItem.Message message -> "train-running.v" + message.schemaVersion();
            case FeedItem.RowChange change -> "tms.schema";
            case FeedItem.WeatherAnswer answer -> "weather.open-meteo-hourly";
            case FeedItem.RemoteFile file -> {
                String name = file.path().substring(file.path().lastIndexOf('/') + 1);
                yield switch (name.substring(0, 4)) {
                    case "WMM_" -> "taf.wagon-movement-1.0";
                    case "RUCH" -> "csv.partner-b-movements";
                    case "time" -> "cif.timetable-1.0";
                    case "mani" -> "reference.manifest";
                    default -> name.startsWith("delays_") ? "csv.delay-reports" : "csv.ref-" + name.replace(".csv", "");
                };
            }
        };
    }

    private static List<String> violations(Dispatch dispatch) {
        Map<String, Contract> contracts = new HashMap<>();
        List<String> found = new ArrayList<>();
        for (FeedItem item : dispatch.items()) {
            byte[] content;
            switch (item) {
                case FeedItem.RemoteFile file -> content = file.content();
                case FeedItem.Message message -> content = message.value();
                case FeedItem.RowChange change -> {
                    continue; // The database checks these itself: see FleetTest
                }
                case FeedItem.WeatherAnswer answer -> {
                    continue; // An answer with gaps to fill in: see WeatherTest
                }
            }
            Contract contract = contracts.computeIfAbsent(contractOf(item), Contract::named);
            contract.violations(content).forEach(problem -> found.add(contractOf(item) + ": " + problem));
        }
        return found;
    }

    @Test
    void withoutFaultsEveryFeedSatisfiesItsContract() {
        assertThat(violations(CLEAN)).isEmpty();
        assertThat(CLEAN.items())
                .extracting(DispatchTest::contractOf)
                .contains("train-running.v1", "csv.ref-locations");
    }

    @Test
    void bothMessageSchemasSatisfyTheirContract() {
        Dispatch drifting = Samples.dispatch("schema_drift", "none");
        assertThat(violations(drifting)).isEmpty();
        assertThat(drifting.items())
                .extracting(DispatchTest::contractOf)
                .contains("train-running.v1", "train-running.v2");
    }

    @Test
    void theSameRequestGivesTheSameBytes() {
        Dispatch again = Samples.dispatch("dst_weekend", "harsh");
        assertThat(Samples.fingerprints(again.items())).isEqualTo(Samples.fingerprints(HARSH.items()));
        assertThat(Samples.truthFingerprints(again)).isEqualTo(Samples.truthFingerprints(HARSH));
        assertThat(again.summary()).isEqualTo(HARSH.summary());
    }

    @Test
    void anotherSeedGivesAnotherWorld() {
        Dispatch other = Dispatch.prepare(new DispatchRequest("dst_weekend", START, 3, 43, "none", null));
        assertThat(other.truth().get("wagon_events.csv"))
                .isNotEqualTo(CLEAN.truth().get("wagon_events.csv"));
    }

    @Test
    void faultsNeverChangeTheTruth() {
        Map<String, String> clean = Samples.truthFingerprints(CLEAN);
        Map<String, String> harsh = Samples.truthFingerprints(HARSH);
        assertThat(harsh.remove("faults.csv")).isNotEqualTo(clean.remove("faults.csv"));
        assertThat(harsh).isEqualTo(clean);
    }

    @Test
    void leavingOutATargetChangesNothingForTheOthers() {
        Dispatch some = Dispatch.prepare(
                new DispatchRequest("dst_weekend", START, 3, 42, "harsh", Set.of(Target.FTP_B, Target.KAFKA)));
        assertThat(Samples.fingerprints(some.items()))
                .isEqualTo(Samples.fingerprints(HARSH.items().stream()
                        .filter(item -> item.target() == Target.FTP_B || item.target() == Target.KAFKA)
                        .toList()));
    }

    @Test
    void itemsAreInTheOrderInWhichTheyBecomeAvailable() {
        assertThat(HARSH.items()).isSortedAccordingTo(java.util.Comparator.comparing(FeedItem::availableAt));
        assertThat(Samples.files(HARSH, "ref/").getLast().path()).isEqualTo("ref/manifest.json");
    }

    @Test
    void aBadRequestIsToldEverythingAtOnce() {
        assertThatThrownBy(() -> new DispatchRequest("holiday", null, 15, 1, "chaos", null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("scenario must be one of")
                .hasMessageContaining("start_date is missing")
                .hasMessageContaining("days must be between 1 and 14")
                .hasMessageContaining("fault_profile must be one of [harsh, mild, none]");
        assertThatThrownBy(() -> new DispatchRequest("storm", START, 0, 1, null, null))
                .hasMessage("days must be between 1 and 14");
        for (int volume : new int[] {0, 21}) {
            assertThatThrownBy(() -> new DispatchRequest("storm", START, 1, 1, null, null, volume))
                    .hasMessage("volume must be between 1 and 20");
        }
    }

    @Test
    void aShortRequestGetsSensibleDefaults() {
        DispatchRequest request = new DispatchRequest("storm", START, 1, 1, null, Set.of());
        assertThat(request.faultProfile()).isEqualTo("mild");
        assertThat(request.targets()).containsExactlyInAnyOrder(Target.values());
        assertThat(request.volume()).isEqualTo(1);
    }
}
