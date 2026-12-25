package io.railyard.parsers;

import static org.assertj.core.api.Assertions.assertThat;

import io.railyard.sim.feed.Dispatch;
import io.railyard.sim.feed.DispatchRequest;
import io.railyard.sim.feed.FeedItem;
import io.railyard.sim.feed.Target;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

/** The parsers against everything the simulator can produce. They share the contract, but no code. */
class SimulatedFeedsTest {

    private static Dispatch dispatch(String faults) {
        return Dispatch.prepare(new DispatchRequest(
                "dst_weekend",
                LocalDate.of(2026, 3, 27),
                3,
                42,
                faults,
                Set.of(Target.FTP_A, Target.FTP_B, Target.SFTP)));
    }

    private static FileParser<?> parserOf(String path) {
        return switch (path.substring(path.indexOf('/') + 1, path.indexOf('_'))) {
            case "WMM" -> new TafXmlParser();
            case "RUCH" -> PartnerBMovements.PARSER;
            case "timetable" -> new CifParser();
            default -> DelayReport.PARSER;
        };
    }

    private static int parsed(FeedItem.RemoteFile file) {
        List<? extends ParseResult<?>> results = read(file);
        assertThat(results).as(file.path()).noneMatch(ParseResult.Rejected.class::isInstance);
        return results.size();
    }

    private static List<? extends ParseResult<?>> read(FeedItem.RemoteFile file) {
        return parserOf(file.path())
                .parse(new ByteArrayInputStream(file.content()))
                .map(result -> (ParseResult<?>) result)
                .toList();
    }

    @Test
    void everyCleanFileIsReadCompletely() {
        Map<String, Integer> records = new TreeMap<>();
        for (FeedItem item : dispatch("none").items()) {
            FeedItem.RemoteFile file = (FeedItem.RemoteFile) item;
            records.merge(parserOf(file.path()).getClass().getSimpleName(), parsed(file), Integer::sum);
        }
        assertThat(records.get("TafXmlParser")).isGreaterThan(10_000);
        assertThat(records.get("CsvParser")).isGreaterThan(10_000);
        assertThat(records.get("CifParser")).isGreaterThan(60);
    }

    @Test
    void exactlyTheBrokenFilesAreRefused() {
        Dispatch harsh = dispatch("harsh");
        String faults = new String(harsh.truth().get("faults.csv"), StandardCharsets.UTF_8);
        int refused = 0;
        for (FeedItem item : harsh.items()) {
            FeedItem.RemoteFile file = (FeedItem.RemoteFile) item;
            if (file.path().endsWith(".done")) {
                continue;
            }
            String original = file.path().replace("_resent", "");
            boolean broken = file.path().contains("_empty")
                    || !file.path().contains("_corrected")
                            && (faults.contains("TRUNCATED_FILE," + file.target() + "," + original + "\n")
                                    || faults.contains("WRONG_ENCODING," + file.target() + "," + original + "\n"));
            boolean violation = false;
            try {
                parsed(file);
            } catch (ContractViolation expected) {
                violation = true;
                refused++;
            }
            assertThat(violation).as(file.path()).isEqualTo(broken);
        }
        assertThat(refused).isGreaterThan(50);
    }

    /** An endless supply of movements, made while it is read. */
    private static final class ManyMovements extends InputStream {
        private static final byte[] HEAD = "<WagonMovementMessage>".getBytes(StandardCharsets.UTF_8);
        private static final byte[] RECORD = """
                <WagonMovement><WagonNumberFreight>218124712173</WagonNumberFreight><EventType>HUMPED</EventType>
                <Location><CountryCodeISO>XA</CountryCodeISO><LocationPrimaryCode>10010</LocationPrimaryCode></Location>
                <EventDateTime>2026-03-27T10:00:00Z</EventDateTime><ReportedDateTime>2026-03-27T10:05:00Z</ReportedDateTime>
                </WagonMovement>""".getBytes(StandardCharsets.UTF_8);
        private static final byte[] TAIL = "</WagonMovementMessage>".getBytes(StandardCharsets.UTF_8);

        private final long records;
        private long written = -1;
        private InputStream current = new ByteArrayInputStream(HEAD);

        private ManyMovements(long records) {
            this.records = records;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : one[0];
        }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            int count = current.read(buffer, offset, length);
            while (count < 0 && written < records) {
                written++;
                current = new ByteArrayInputStream(written == records ? TAIL : RECORD);
                count = current.read(buffer, offset, length);
            }
            return count;
        }
    }

    @Test
    void aFileLargerThanTheMemoryIsNoProblem() {
        long records = 1 + Runtime.getRuntime().maxMemory() / ManyMovements.RECORD.length;
        assertThat(new TafXmlParser().parse(new ManyMovements(records)).count()).isEqualTo(records);
    }
}
