package io.railyard.sim.feed;

import static io.railyard.sim.feed.Samples.CLEAN;
import static io.railyard.sim.feed.Samples.HARSH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.railyard.sim.model.Network;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

/** Timetables, delay reports, train running and reference data, compared with the ground truth. */
class InfrastructureFeedsTest {

    private static final Network NETWORK = Network.load();
    private static final DateTimeFormatter YYMMDD = DateTimeFormatter.ofPattern("yyMMdd");

    /** A schedule as it stands in the file: the BS record and the stops as TIPLOC to printed time. */
    private record Schedule(String bs, List<String> stops) {

        boolean appliesOn(LocalDate date) {
            return !LocalDate.parse(bs.substring(9, 15), YYMMDD).isAfter(date)
                    && !LocalDate.parse(bs.substring(15, 21), YYMMDD).isBefore(date)
                    && bs.charAt(21 + date.getDayOfWeek().getValue() - 1) == '1';
        }
    }

    /** The smallest possible reader of the timetable files: apply N, R and D, then C beats O and N, which beat P. */
    private static Map<String, Instant[]> effective(LocalDate date) {
        Map<String, Schedule> schedules = new HashMap<>();
        for (FeedItem.RemoteFile file : Samples.files(CLEAN, "outbox/timetable_")) {
            Schedule current = null;
            for (String line : new String(file.content(), StandardCharsets.US_ASCII).split("\n")) {
                String type = line.substring(0, 2);
                if (type.equals("BS")) {
                    current = new Schedule(line, new ArrayList<>());
                    String key = line.substring(3, 15) + line.charAt(79);
                    if (line.charAt(2) == 'D') {
                        assertThat(schedules.remove(key)).as("deleted " + key).isNotNull();
                    } else {
                        assertThat(schedules.put(key, current) != null).isEqualTo(line.charAt(2) == 'R');
                    }
                } else if (type.startsWith("L")) {
                    current.stops.add(line);
                }
            }
        }
        Map<String, Schedule> best = new TreeMap<>();
        schedules.values().stream()
                .filter(schedule -> schedule.appliesOn(date))
                .sorted(Comparator.comparing(schedule -> "PNOC".indexOf(schedule.bs.charAt(79))))
                .forEach(schedule -> best.put(schedule.bs.substring(32, 40).strip(), schedule));
        Map<String, Instant[]> trains = new TreeMap<>();
        best.forEach((train, schedule) -> {
            if (schedule.bs.charAt(79) != 'C') {
                trains.put(train + "/" + date, times(schedule.stops, date));
            }
        });
        return trains;
    }

    /** ADR-0011: anchor the departure, then add up the elapsed time between the printed clocks. */
    private static Instant[] times(List<String> stops, LocalDate date) {
        Instant departure = null;
        Instant last = null;
        LocalTime clock = null;
        int offset = 0;
        for (String stop : stops) {
            Network.Location place = NETWORK.locations().stream()
                    .filter(location ->
                            location.tiploc().equals(stop.substring(2, 10).strip()))
                    .findFirst()
                    .orElseThrow();
            int standard = place.timezone()
                    .getRules()
                    .getStandardOffset(Instant.EPOCH.plus(Duration.ofDays(20_000)))
                    .getTotalSeconds();
            for (String printed : stop.substring(10, 25).split("(?<=\\G.{5})")) {
                if (!printed.matches("[0-9]{4}[H ]")) {
                    continue;
                }
                LocalTime time = LocalTime.of(
                        Integer.parseInt(printed.substring(0, 2)),
                        Integer.parseInt(printed.substring(2, 4)),
                        printed.charAt(4) == 'H' ? 30 : 0);
                if (departure == null) {
                    departure = date.atTime(time).atZone(place.timezone()).toInstant();
                    last = departure;
                } else {
                    long elapsed = Duration.between(clock, time).toSeconds() - (standard - offset);
                    last = last.plusSeconds(Math.floorMod(elapsed, 86_400L));
                }
                clock = time;
                offset = standard;
            }
        }
        return new Instant[] {departure, last};
    }

    @Test
    void theTimetableFilesDescribeTheTrainsThatWerePlanned() {
        Map<String, Instant> plannedArrivals = new HashMap<>();
        Samples.WORLD
                .history()
                .runs()
                .forEach(run -> plannedArrivals.put(
                        run.uid().toString(),
                        run.plannedArrival(run.path().stops().size() - 1)));
        int trains = 0;
        for (int day = 0; day < 3; day++) {
            Map<String, Instant[]> effective = effective(Samples.START.plusDays(day));
            trains += effective.size();
            effective.forEach((uid, times) -> assertThat(times[1]).as(uid).isEqualTo(plannedArrivals.get(uid)));
            String suffix = "/" + Samples.START.plusDays(day);
            assertThat(effective.keySet())
                    .isEqualTo(plannedArrivals.keySet().stream()
                            .filter(uid -> uid.endsWith(suffix))
                            .collect(java.util.stream.Collectors.toSet()));
        }
        assertThat(trains).isEqualTo(plannedArrivals.size()).isGreaterThan(150);
    }

    @Test
    void aFullTimetableComesEveryWeek() {
        Dispatch twoWeeks = Dispatch.prepare(new DispatchRequest("normal_week", Samples.START, 14, 7, "none", null));
        assertThat(Samples.files(twoWeeks, "outbox/timetable_F"))
                .extracting(FeedItem.RemoteFile::path)
                .containsExactly("outbox/timetable_F_20260326.cif", "outbox/timetable_F_20260402.cif");
        assertThat(Samples.files(twoWeeks, "outbox/timetable_U")).hasSize(12);
    }

    @Test
    void afterAllRestatementsTheBlameIsRight() {
        Map<List<String>, List<String>> truth = new HashMap<>();
        for (List<String> row : Samples.truth(HARSH, "delay_incidents.csv")) {
            if (Integer.parseInt(row.get(5)) >= 180) {
                String tiploc = NETWORK.location(Integer.parseInt(row.get(1))).tiploc();
                String minutes = Long.toString(Math.round(Integer.parseInt(row.get(5)) / 60.0));
                truth.put(List.of(row.get(0), tiploc, row.get(2)), List.of(minutes, row.get(3), row.get(4)));
            }
        }
        Map<List<String>, List<String>> reported = new HashMap<>();
        int corrections = 0;
        for (FeedItem.RemoteFile file : Samples.files(HARSH, "outbox/delays_")) {
            if (file.path().contains("_empty") || isTruncated(file)) {
                continue;
            }
            for (List<String> row : Samples.rows(file.content(), StandardCharsets.UTF_8, ",", "\n")) {
                List<String> key = List.of(row.get(0) + "/" + row.get(1), row.get(2), row.get(3));
                List<String> line = List.of(row.get(5), row.get(6), row.get(7));
                if (row.get(4).equals("2")) {
                    corrections++;
                    assertThat(file.path()).contains("_R");
                    reported.put(key, line);
                } else {
                    reported.putIfAbsent(key, line);
                }
            }
        }
        assertThat(corrections).isGreaterThan(5);
        assertThat(reported).isEqualTo(truth);
    }

    private static boolean isTruncated(FeedItem.RemoteFile file) {
        return Samples.truth(HARSH, "faults.csv").contains(List.of("TRUNCATED_FILE", "sftp", file.path()));
    }

    @Test
    void trainRunningMessagesMatchTheTruth() throws IOException {
        List<List<String>> reported = new ArrayList<>();
        for (FeedItem.Message message : Samples.messages(CLEAN)) {
            JsonNode json = new ObjectMapper().readTree(message.value());
            String uid = json.get("train_number").asText() + "/"
                    + json.get("origin_departure_date").asText();
            assertThat(message.key()).isEqualTo(uid);
            assertThat(message.availableAt())
                    .isAfter(Instant.parse(json.get("event_ts").asText()));
            reported.add(List.of(
                    uid, json.get("event_type").asText(), json.get("event_ts").asText()));
        }
        assertThat(reported)
                .containsExactlyInAnyOrderElementsOf(Samples.truth(CLEAN, "train_running.csv").stream()
                        .map(row -> List.of(row.get(0), row.get(3), row.get(5)))
                        .toList());
    }

    @Test
    void poisonIsNotJson() {
        List<FeedItem.Message> poison = Samples.messages(HARSH).stream()
                .filter(message -> !new String(message.value(), StandardCharsets.UTF_8).endsWith("}"))
                .toList();
        assertThat(poison)
                .isNotEmpty()
                .allSatisfy(message -> assertThatThrownBy(() -> new ObjectMapper().readTree(message.value()))
                        .isInstanceOf(IOException.class));
    }

    @Test
    void theCrosswalkKnowsEveryCodeInTheFeeds() {
        List<List<String>> xref = Samples.rows(
                Samples.files(CLEAN, "ref/location_xref.csv").getFirst().content(), StandardCharsets.UTF_8, ",", "\n");
        assertThat(xref).hasSize(3 * NETWORK.locations().size());
        assertThat(xref).contains(List.of("TAF", "XA10010", "1"), List.of("PARTNER_B", "SWK", "3"));
    }

    @Test
    void valuesThatWouldNeedQuotingAreRefused() {
        for (String value : List.of("a,b", "a\"b", "a\nb")) {
            assertThatThrownBy(() -> new Csv(",", "\n", "column").row(value)).hasMessageContaining("needs quoting");
        }
    }
}
