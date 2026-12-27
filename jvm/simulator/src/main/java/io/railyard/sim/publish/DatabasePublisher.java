package io.railyard.sim.publish;

import io.railyard.sim.feed.FeedItem;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Writes to the legacy fleet database the way its own application would. A row that already has the wanted values is left
 * alone, so repeating a scenario does not look like new changes.
 */
final class DatabasePublisher implements Publisher {

    /** Table to its statement. The order of the parameters is the alphabetical order of the columns. */
    private static final Map<String, String> UPSERTS = Map.of(
            "wagon",
            """
                    MERGE INTO tms.wagon t
                    USING (SELECT CAST(? AS timestamp with time zone) AS changed_at, CAST(? AS numeric(5, 1)) AS payload_t,
                                  CAST(? AS varchar(10)) AS type_code, CAST(? AS varchar(12)) AS wagon_no) s
                    ON t.wagon_no = s.wagon_no
                    WHEN MATCHED AND (t.type_code <> s.type_code OR t.payload_t <> s.payload_t
                                      OR t.changed_at <> s.changed_at) THEN
                        UPDATE SET type_code = s.type_code, payload_t = s.payload_t, changed_at = s.changed_at,
                                   updated_at = current_timestamp
                    WHEN NOT MATCHED THEN INSERT (wagon_no, type_code, payload_t, changed_at, updated_at)
                        VALUES (s.wagon_no, s.type_code, s.payload_t, s.changed_at, current_timestamp)
                    """,
            "consignment",
            """
                    MERGE INTO tms.consignment t
                    USING (SELECT CAST(? AS varchar(12)) AS consignment_no, CAST(? AS varchar(7)) AS destination_code,
                                  CAST(? AS varchar(7)) AS origin_code,
                                  CAST(? AS timestamp with time zone) AS released_at, CAST(? AS varchar(12)) AS wagon_no) s
                    ON t.consignment_no = s.consignment_no
                    WHEN MATCHED AND (t.wagon_no <> s.wagon_no OR t.destination_code <> s.destination_code
                                      OR t.origin_code <> s.origin_code OR t.released_at <> s.released_at) THEN
                        UPDATE SET wagon_no = s.wagon_no, destination_code = s.destination_code,
                                   origin_code = s.origin_code, released_at = s.released_at, updated_at = current_timestamp
                    WHEN NOT MATCHED THEN
                        INSERT (consignment_no, wagon_no, origin_code, destination_code, released_at, updated_at)
                        VALUES (s.consignment_no, s.wagon_no, s.origin_code, s.destination_code, s.released_at,
                                current_timestamp)
                    """,
            "wagon_keeper",
            period("wagon_keeper", "keeper_code"),
            "maintenance_status",
            period("maintenance_status", "status"));

    private final Connection connection;
    private final Map<String, PreparedStatement> statements = new HashMap<>();

    private DatabasePublisher(Connection connection) throws SQLException {
        this.connection = connection;
        for (Map.Entry<String, String> upsert : UPSERTS.entrySet()) {
            statements.put(upsert.getKey(), connection.prepareStatement(upsert.getValue()));
        }
    }

    /** {@code since} sorts between the other two for one table and before both for the other, hence the two shapes. */
    private static String period(String table, String column) {
        String value = "CAST(? AS varchar(10)) AS " + column;
        String since = "CAST(? AS timestamp with time zone) AS since";
        String first = column.compareTo("since") < 0 ? value + ", " + since : since + ", " + value;
        return """
                MERGE INTO tms.%1$s t
                USING (SELECT %2$s, CAST(? AS varchar(12)) AS wagon_no) s
                ON t.wagon_no = s.wagon_no AND t.since = s.since
                WHEN MATCHED AND t.%3$s <> s.%3$s THEN UPDATE SET %3$s = s.%3$s, updated_at = current_timestamp
                WHEN NOT MATCHED THEN INSERT (wagon_no, since, %3$s, updated_at)
                    VALUES (s.wagon_no, s.since, s.%3$s, current_timestamp)
                """.formatted(table, first, column);
    }

    /** Creates the tables if they are missing, as an old application would have done long ago. */
    static DatabasePublisher connect(String url, String user, String password) throws IOException {
        try (InputStream ddl = DatabasePublisher.class.getResourceAsStream("/contracts/tms/schema.sql")) {
            Connection connection = DriverManager.getConnection(url, user, password);
            try (Statement statement = connection.createStatement()) {
                statement.execute(new String(ddl.readAllBytes(), StandardCharsets.UTF_8));
            }
            return new DatabasePublisher(connection);
        } catch (SQLException refused) {
            throw new IOException("the fleet database refused: " + refused.getMessage(), refused);
        }
    }

    @Override
    public void publish(FeedItem item) throws IOException {
        FeedItem.RowChange change = (FeedItem.RowChange) item;
        try {
            if (change.deletion()) {
                delete(change.values().get("wagon_no"));
            } else {
                PreparedStatement upsert = statements.get(change.table());
                int position = 1;
                for (String value : change.values().values()) {
                    upsert.setString(position++, value);
                }
                upsert.executeUpdate();
            }
        } catch (SQLException refused) {
            throw new IOException("the fleet database refused: " + refused.getMessage(), refused);
        }
    }

    private void delete(String wagon) throws SQLException {
        // Its consignment notes stay: they are business papers and not properties of the wagon.
        for (String table : List.of("wagon", "wagon_keeper", "maintenance_status")) {
            try (PreparedStatement delete =
                    connection.prepareStatement("DELETE FROM tms." + table + " WHERE wagon_no = ?")) {
                delete.setString(1, wagon);
                delete.executeUpdate();
            }
        }
    }

    @Override
    public void close() throws IOException {
        try {
            connection.close();
        } catch (SQLException refused) {
            throw new IOException("the fleet database refused: " + refused.getMessage(), refused);
        }
    }
}
