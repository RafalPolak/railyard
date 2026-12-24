package io.railyard.sim.feed;

import static io.railyard.sim.feed.Samples.CLEAN;
import static io.railyard.sim.feed.Samples.HARSH;
import static org.assertj.core.api.Assertions.assertThat;

import io.railyard.domain.WagonNumber;
import io.railyard.sim.model.Network;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** Reads the partner feeds with a few lines of its own and compares them with what really happened. */
class WagonFeedsTest {

    private static final Network NETWORK = Network.load();
    private static final Pattern MOVEMENT = Pattern.compile("<WagonMovement>.*?</WagonMovement>", Pattern.DOTALL);
    private static final DateTimeFormatter LOCAL = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private static List<String> movements(List<FeedItem.RemoteFile> files) {
        List<String> found = new ArrayList<>();
        for (FeedItem.RemoteFile file : files) {
            Matcher matcher = MOVEMENT.matcher(new String(file.content(), StandardCharsets.UTF_8));
            while (matcher.find()) {
                found.add(matcher.group());
            }
        }
        return found;
    }

    private static String value(String xml, String element) {
        Matcher matcher =
                Pattern.compile("<%s>(.*?)</%s>".formatted(element, element)).matcher(xml);
        return matcher.find() ? matcher.group(1) : "";
    }

    private static Set<List<String>> trueEvents(String reporter) {
        Set<List<String>> events = new HashSet<>();
        for (List<String> row : Samples.truth(CLEAN, "wagon_events.csv")) {
            if (NETWORK.location(Integer.parseInt(row.get(2))).reporters().contains(reporter)) {
                events.add(row);
            }
        }
        return events;
    }

    @Test
    void partnerAReportsExactlyWhatHappened() {
        Set<List<String>> reported = new HashSet<>();
        for (String xml : movements(Samples.files(CLEAN, "outbox/WMM_"))) {
            String code = value(xml, "CountryCodeISO") + value(xml, "LocationPrimaryCode");
            String train = value(xml, "OperationalTrainNumber");
            reported.add(List.of(
                    value(xml, "WagonNumberFreight"),
                    value(xml, "EventType"),
                    Integer.toString(NETWORK.location(io.railyard.domain.LocationCode.parse(code))
                            .id()),
                    OffsetDateTime.parse(value(xml, "EventDateTime"))
                            .toInstant()
                            .toString(),
                    train.isEmpty() ? "" : train + "/" + value(xml, "OriginDepartureDate"),
                    value(xml, "ClassificationTrack")));
        }
        assertThat(reported).isEqualTo(trueEvents("RA"));
    }

    @Test
    void partnerBReportsWhatHappenedInItsOwnWordsAndOnItsOwnClock() {
        Map<String, Network.Location> places = new HashMap<>();
        NETWORK.locations().forEach(location -> places.put(location.localCode(), location));
        Set<List<String>> truth = trueEvents("RB");
        Map<String, List<List<String>>> byWagon =
                truth.stream().collect(java.util.stream.Collectors.groupingBy(List::getFirst));

        Set<List<String>> reported = new HashSet<>();
        for (FeedItem.RemoteFile file : Samples.files(CLEAN, "export/")) {
            for (List<String> row : Samples.rows(file.content(), PartnerBFeed.LATIN_2, ";", "\r\n")) {
                Network.Location place = places.get(row.get(2));
                assertThat(row.get(3)).isEqualTo(place.localName());
                Instant at = LocalDateTime.parse(row.get(4), LOCAL)
                        .atZone(place.timezone())
                        .toInstant();
                // The same wagon can do the same thing twice, so take the nearest true event.
                List<String> match = byWagon.getOrDefault(row.getFirst(), List.of()).stream()
                        .filter(k -> k.get(1).equals(TYPES.get(row.get(1))))
                        .filter(k -> k.get(2).equals(Integer.toString(place.id())))
                        .filter(k -> Duration.between(Instant.parse(k.get(3)), at)
                                        .abs()
                                        .compareTo(Duration.ofSeconds(90))
                                <= 0)
                        .findFirst()
                        .orElseThrow(() -> new AssertionError("never happened: " + row));
                assertThat(match.get(4)).isEqualTo(row.get(5).isEmpty() ? "" : row.get(5) + "/" + row.get(6));
                assertThat(match.get(5)).isEqualTo(row.get(7));
                reported.add(match);
            }
        }
        assertThat(reported).isEqualTo(truth);
    }

    private static final Map<String, String> TYPES = Map.of(
            "PRZ", "ARRIVED",
            "OGL", "INSPECTED",
            "USZ", "BAD_ORDERED",
            "GOR", "HUMPED",
            "KLA", "CLASSIFIED",
            "ZES", "ASSEMBLED",
            "ODJ", "DEPARTED",
            "DOR", "DELIVERED",
            "ZWO", "RELEASED");

    @Test
    void theSkippedHourNeverShowsUpInLocalTimes() {
        for (FeedItem.RemoteFile file : Samples.files(CLEAN, "export/")) {
            assertThat(Samples.rows(file.content(), PartnerBFeed.LATIN_2, ";", "\r\n"))
                    .noneMatch(row -> row.get(2).equals("SWK") && row.get(4).startsWith("2026-03-29 03:"));
        }
    }

    @Test
    void wrongCheckDigitsAreExactlyTheInjectedOnes() {
        long wrong = movements(Samples.files(HARSH, "outbox/WMM_").stream()
                        .filter(file -> !file.path().contains("_resent"))
                        .toList())
                .stream()
                .distinct()
                .map(xml -> value(xml, "WagonNumberFreight"))
                .filter(number -> !WagonNumber.validate(number).errors().isEmpty())
                .count();
        assertThat(wrong).isEqualTo(injected(Fault.INVALID_CHECK_DIGIT, "ftp_a").size());
    }

    @Test
    void unknownLocationsAreExactlyTheInjectedOnes() {
        long unknown = movements(Samples.files(HARSH, "outbox/WMM_").stream()
                        .filter(file -> !file.path().contains("_resent"))
                        .toList())
                .stream()
                .distinct()
                .filter(xml -> value(xml, "LocationPrimaryCode").equals("99999"))
                .count();
        assertThat(unknown).isEqualTo(injected(Fault.UNKNOWN_LOCATION, "ftp_a").size());
    }

    private static List<String> injected(Fault fault, String target) {
        return Samples.truth(HARSH, "faults.csv").stream()
                .filter(row -> row.get(0).equals(fault.name()) && row.get(1).equals(target))
                .map(row -> row.get(2))
                .toList();
    }

    @Test
    void faultRatesMatchTheProfile() {
        int events = trueEvents("RA").size();
        assertThat(injected(Fault.DUPLICATE, "ftp_a").size() / (double) events).isBetween(0.04, 0.06);
        assertThat(injected(Fault.LATE, "ftp_a").size() / (double) events).isBetween(0.07, 0.09);
        assertThat(injected(Fault.UNKNOWN_LOCATION, "ftp_a").size() / (double) events)
                .isBetween(0.007, 0.013);
    }

    @Test
    void everyBrokenFileIsFollowedByAGoodOne() {
        Map<String, FeedItem.RemoteFile> files = new HashMap<>();
        Samples.files(HARSH, "").forEach(file -> files.put(file.path(), file));
        for (Fault fault : List.of(Fault.TRUNCATED_FILE, Fault.WRONG_ENCODING)) {
            assertThat(injected(fault, "ftp_b")).isNotEmpty().allSatisfy(path -> {
                FeedItem.RemoteFile corrected = files.get(path.replace(".csv", "_corrected.csv"));
                assertThat(corrected.content()).isNotEqualTo(files.get(path).content());
                assertThat(corrected.availableAt()).isAfter(files.get(path).availableAt());
            });
        }
        assertThat(injected(Fault.EMPTY_FILE, "ftp_b"))
                .isNotEmpty()
                .allSatisfy(path -> assertThat(
                                files.get(path.replace(".csv", "_empty.csv")).content())
                        .isEmpty());
        assertThat(injected(Fault.RESENT_FILE, "ftp_b"))
                .isNotEmpty()
                .allSatisfy(path -> assertThat(
                                files.get(path.replace(".csv", "_resent.csv")).content())
                        .isEqualTo(files.get(path).content()));
        assertThat(injected(Fault.ORPHAN_MARKER, "ftp_a"))
                .isNotEmpty()
                .allSatisfy(path -> assertThat(files)
                        .containsKey(path.replace(".xml", "_lost.xml.done"))
                        .doesNotContainKey(path.replace(".xml", "_lost.xml")));
        assertThat(injected(Fault.ORPHAN_MARKER, "ftp_b")).isEmpty();
    }

    @Test
    void lateReportsArriveInLaterFiles() {
        Instant end = Samples.WORLD.at(3, 0);
        assertThat(Samples.files(CLEAN, "outbox/WMM_").getLast().availableAt()).isBefore(end.plusSeconds(3 * 3600));
        assertThat(Samples.files(HARSH, "outbox/WMM_").getLast().availableAt()).isAfter(end.plusSeconds(24 * 3600));
    }

    @Test
    void duringAnOutageAPartnerIsSilentAndThenCatchesUp() {
        Dispatch outage = Samples.dispatch("partner_outage", "none");
        Instant down = Samples.WORLD.hour(30);
        Instant back = Samples.WORLD.hour(42);
        List<FeedItem.RemoteFile> partnerA = Samples.files(outage, "outbox/WMM_");
        assertThat(partnerA)
                .noneMatch(file -> file.availableAt().isAfter(down.plusSeconds(3600))
                        && file.availableAt().isBefore(back));
        FeedItem.RemoteFile catchUp = partnerA.stream()
                .filter(file -> file.availableAt().isAfter(back))
                .findFirst()
                .orElseThrow();
        assertThat(movements(List.of(catchUp)).size())
                .isGreaterThan(movements(Samples.files(CLEAN, "outbox/WMM_")).size() / 10);
        assertThat(movements(partnerA)).hasSameSizeAs(movements(Samples.files(CLEAN, "outbox/WMM_")));
        assertThat(Samples.fingerprints(List.copyOf(Samples.files(outage, "export/"))))
                .isEqualTo(Samples.fingerprints(List.copyOf(Samples.files(CLEAN, "export/"))));
    }
}
