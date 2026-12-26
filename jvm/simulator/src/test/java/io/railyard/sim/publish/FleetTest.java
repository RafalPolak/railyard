package io.railyard.sim.publish;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.railyard.sim.feed.Dispatch;
import io.railyard.sim.feed.DispatchRequest;
import io.railyard.sim.feed.FeedItem;
import io.railyard.sim.feed.Target;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The simulated fleet in a real database (H2, with the statements that Postgres gets). */
class FleetTest {

    private static final String URL = "jdbc:h2:mem:fleet;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE";
    private static final Dispatch DISPATCH = Dispatch.prepare(
            new DispatchRequest("dst_weekend", LocalDate.of(2026, 3, 27), 3, 42, "none", Set.of(Target.TMS)));

    private Connection database;

    @BeforeEach
    void open() throws SQLException {
        database = DriverManager.getConnection(URL, "tms", "secret");
    }

    @AfterEach
    void close() throws SQLException {
        database.close();
    }

    private static void publishAll() throws IOException {
        try (Publisher publisher = Endpoints.fromEnvironment(
                        Map.of("SIM_TMS_URL", URL, "LEGACY_TMS_PASSWORD", "secret"))
                .connect(Target.TMS)) {
            for (FeedItem item : DISPATCH.items()) {
                publisher.publish(item);
            }
        }
    }

    private List<String> query(String sql) throws SQLException {
        List<String> rows = new ArrayList<>();
        try (Statement statement = database.createStatement();
                ResultSet result = statement.executeQuery(sql)) {
            while (result.next()) {
                List<String> row = new ArrayList<>();
                for (int column = 1; column <= result.getMetaData().getColumnCount(); column++) {
                    row.add(result.getString(column));
                }
                rows.add(String.join(",", row));
            }
        }
        return rows;
    }

    /** The end state of the database, in the columns of the ground truth. */
    private Set<String> endState() throws SQLException {
        return new TreeSet<>(query("""
                SELECT w.wagon_no, w.type_code, w.payload_t,
                       (SELECT keeper_code FROM tms.wagon_keeper k WHERE k.wagon_no = w.wagon_no
                        ORDER BY since DESC FETCH FIRST 1 ROW ONLY),
                       (SELECT status FROM tms.maintenance_status m WHERE m.wagon_no = w.wagon_no
                        ORDER BY since DESC FETCH FIRST 1 ROW ONLY),
                       (SELECT count(*) FROM tms.wagon_keeper k WHERE k.wagon_no = w.wagon_no),
                       (SELECT count(*) FROM tms.maintenance_status m WHERE m.wagon_no = w.wagon_no)
                FROM tms.wagon w"""));
    }

    @Test
    void theDatabaseEndsWhereTheTruthSays() throws Exception {
        publishAll();
        List<String> truth = new String(DISPATCH.truth().get("fleet.csv"), StandardCharsets.UTF_8)
                .lines()
                .skip(1)
                .toList();
        assertThat(truth).hasSize(1500);
        assertThat(endState())
                .containsExactlyInAnyOrderElementsOf(truth.stream()
                        .filter(row -> row.endsWith(",false"))
                        .map(row -> row.replace(",false", ""))
                        .toList());
        // Something of everything: sold wagons, sold twice, re-rated, repaired, scrapped
        assertThat(truth).anyMatch(row -> row.matches(".*,2,[0-9]+,.*"));
        assertThat(truth).anyMatch(row -> row.matches(".*,3,[0-9]+,.*"));
        assertThat(truth).anyMatch(row -> row.matches(".*,[0-9]+,[23],.*"));
        assertThat(truth).anyMatch(row -> row.endsWith(",true"));
        assertThat(query("SELECT DISTINCT payload_t FROM tms.wagon WHERE type_code = 'Eanos' ORDER BY 1"))
                .containsExactly("65.0", "66.5");
    }

    @Test
    void repeatingAScenarioChangesNothing() throws Exception {
        publishAll();
        Set<String> before = new TreeSet<>(query("SELECT * FROM tms.wagon_keeper"));
        Thread.sleep(5);
        publishAll();
        assertThat(new TreeSet<>(query("SELECT * FROM tms.wagon_keeper"))).isEqualTo(before);
    }

    @Test
    void aNewValueIsANewChange() throws Exception {
        try (Publisher publisher = Endpoints.fromEnvironment(
                        Map.of("SIM_TMS_URL", URL, "LEGACY_TMS_PASSWORD", "secret"))
                .connect(Target.TMS)) {
            for (String status : List.of("OK", "IN_REPAIR")) {
                publisher.publish(new FeedItem.RowChange(
                        "maintenance_status",
                        false,
                        new TreeMap<>(Map.of("wagon_no", "1", "since", "2026-03-27T10:00:00Z", "status", status)),
                        Instant.EPOCH));
            }
            assertThat(query("SELECT status FROM tms.maintenance_status")).containsExactly("IN_REPAIR");
            assertThatThrownBy(() -> publisher.publish(new FeedItem.RowChange(
                            "wagon_keeper",
                            false,
                            new TreeMap<>(Map.of("wagon_no", "1", "since", "yesterday", "keeper_code", "RA")),
                            Instant.EPOCH)))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("the fleet database refused");
        }
    }

    @Test
    void aDatabaseThatIsNotThereIsAnError() {
        Map<String, String> settings =
                Map.of("SIM_TMS_URL", "jdbc:h2:tcp://127.0.0.1:1/none", "LEGACY_TMS_PASSWORD", "secret");
        assertThatThrownBy(() -> Endpoints.fromEnvironment(settings).connect(Target.TMS))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("the fleet database refused");
    }
}
