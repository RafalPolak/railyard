package io.railyard.parsers;

import io.railyard.domain.DataError;
import io.railyard.parsers.TimetableRecord.Header;
import io.railyard.parsers.TimetableRecord.Stop;
import io.railyard.parsers.TimetableRecord.Stp;
import io.railyard.parsers.TimetableRecord.Transaction;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.ResolverStyle;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Spliterators;
import java.util.function.Consumer;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Timetables in 80-column records. A small state machine: {@code HD}, then schedules of {@code BS BX LO LI* LT}, then
 * {@code ZZ}. The trailer is the only sign that the file is complete.
 *
 * <p>The order of the records is structure, so a mistake there breaks the file. A field that cannot be read rejects only
 * its schedule.
 */
public final class CifParser implements FileParser<TimetableRecord> {

    private static final int RECORD_LENGTH = 80;
    /** Enough to say how wrong a line is. Without a limit, a file without line ends would fill the memory. */
    private static final int MOST_CHARACTERS = 1_000;

    /** Two-digit years mean this century. */
    private static final DateTimeFormatter YYMMDD = twoDigitYear("", "MMdd");

    private static final DateTimeFormatter DDMMYY = twoDigitYear("ddMM", "");

    private static DateTimeFormatter twoDigitYear(String before, String after) {
        DateTimeFormatterBuilder builder = new DateTimeFormatterBuilder();
        if (!before.isEmpty()) {
            builder.appendPattern(before);
        }
        builder.appendValueReduced(ChronoField.YEAR, 2, 2, 2000);
        if (!after.isEmpty()) {
            builder.appendPattern(after);
        }
        return builder.toFormatter().withResolverStyle(ResolverStyle.STRICT);
    }

    @Override
    public Stream<ParseResult<TimetableRecord>> parse(InputStream file) {
        return StreamSupport.stream(new Schedules(file), false);
    }

    /** A line with its number. Columns are counted from 1, as in the documentation of the format. */
    private record Line(long number, String text) {

        /** The first two letters say what kind of record it is. */
        String type() {
            return text.substring(0, 2);
        }

        /** Both ends included, as in the documentation of the format. */
        String columns(int first, int last) {
            return text.substring(first - 1, last);
        }
    }

    private static final class Schedules extends Spliterators.AbstractSpliterator<ParseResult<TimetableRecord>> {

        private final BufferedReader reader;
        private final Header header;
        private long number;
        private Line current;

        private Schedules(InputStream file) {
            super(Long.MAX_VALUE, ORDERED | NONNULL);
            reader = new BufferedReader(new InputStreamReader(file, StandardCharsets.US_ASCII));
            Line first = read();
            if (first == null) {
                throw new ContractViolation(ContractViolation.Code.EMPTY, "not even a header");
            }
            if (!first.type().equals("HD")) {
                throw malformed(first, "expected HD");
            }
            try {
                header = header(first);
            } catch (DateTimeException | IllegalArgumentException unreadable) {
                throw malformed(first, unreadable.getMessage());
            }
            current = read();
        }

        @Override
        public boolean tryAdvance(Consumer<? super ParseResult<TimetableRecord>> action) {
            if (current == null) {
                throw new ContractViolation(ContractViolation.Code.TRUNCATED, "the ZZ record is missing");
            }
            if (current.type().equals("ZZ")) {
                Line extra = read();
                if (extra != null) {
                    throw malformed(extra, "nothing may follow ZZ");
                }
                return false;
            }
            if (!current.type().equals("BS")) {
                throw malformed(current, "expected BS or ZZ");
            }
            List<Line> schedule = schedule();
            StringBuilder raw = new StringBuilder();
            schedule.forEach(line -> raw.append(line.text).append('\n'));
            action.accept(ParseResult.of(
                    schedule.getFirst().number,
                    raw.toString(),
                    DataError.check(DataError.Reason.INVALID_FIELD, () -> timetableRecord(header, schedule))));
            return true;
        }

        /** The lines of one schedule. Afterwards {@code current} is the line that follows it. */
        private List<Line> schedule() {
            List<Line> lines = new ArrayList<>(List.of(current));
            current = read();
            if (current != null && current.type().equals("BX")) {
                take(lines, "BX");
                take(lines, "LO");
                while (current != null && current.type().equals("LI")) {
                    take(lines, "LI");
                }
                take(lines, "LT");
            }
            return lines;
        }

        private void take(List<Line> lines, String type) {
            if (current == null) {
                throw new ContractViolation(ContractViolation.Code.TRUNCATED, "ends within a schedule");
            }
            if (!current.type().equals(type)) {
                throw malformed(current, "expected " + type);
            }
            lines.add(current);
            current = read();
        }

        private Line read() {
            try {
                String text = nextLine();
                if (text == null) {
                    return null;
                }
                number++;
                Line line = new Line(number, text);
                if (text.length() != RECORD_LENGTH) {
                    // A short last line is an upload that stopped; anywhere else it is a broken file.
                    boolean last = nextLine() == null;
                    throw last
                            ? new ContractViolation(ContractViolation.Code.TRUNCATED, "line " + number + " is cut off")
                            : malformed(line, text.length() + " characters instead of " + RECORD_LENGTH);
                }
                return line;
            } catch (IOException unreadable) {
                throw new UncheckedIOException(unreadable);
            }
        }

        /** Like {@link BufferedReader#readLine()}, but it gives up on a line that never ends. */
        private String nextLine() throws IOException {
            StringBuilder text = new StringBuilder();
            int c = reader.read();
            if (c < 0) {
                return null;
            }
            for (; c >= 0 && c != '\n'; c = reader.read()) {
                text.append((char) c);
                if (text.length() > MOST_CHARACTERS) {
                    throw new ContractViolation(
                            ContractViolation.Code.MALFORMED, "line " + (number + 1) + " does not end");
                }
            }
            boolean windows = !text.isEmpty() && text.charAt(text.length() - 1) == '\r';
            return windows ? text.substring(0, text.length() - 1) : text.toString();
        }

        private static ContractViolation malformed(Line line, String problem) {
            return new ContractViolation(ContractViolation.Code.MALFORMED, "line " + line.number + ": " + problem);
        }
    }

    private static Header header(Line hd) {
        LocalDateTime extractedAt = LocalDate.parse(hd.columns(23, 28), DDMMYY).atTime(time(hd.columns(29, 32) + " "));
        return new Header(extractedAt, hd.columns(33, 39), hd.columns(47, 47).equals("F"));
    }

    private static TimetableRecord timetableRecord(Header header, List<Line> lines) {
        Line bs = lines.getFirst();
        try {
            List<Stop> stops = new ArrayList<>();
            for (Line line : lines.subList(Math.min(2, lines.size()), lines.size())) {
                stops.add(stop(line));
            }
            Transaction transaction = switch (bs.columns(3, 3)) {
                case "N" -> Transaction.NEW;
                case "R" -> Transaction.REVISE;
                case "D" -> Transaction.DELETE;
                default -> throw new IllegalArgumentException("unknown transaction " + bs.columns(3, 3));
            };
            Stp stp = switch (bs.columns(80, 80)) {
                case "P" -> Stp.PERMANENT;
                case "N" -> Stp.NEW;
                case "O" -> Stp.OVERLAY;
                case "C" -> Stp.CANCELLED;
                default -> throw new IllegalArgumentException("unknown STP indicator " + bs.columns(80, 80));
            };
            boolean onlyBs = transaction == Transaction.DELETE || stp == Stp.CANCELLED;
            if (onlyBs != stops.isEmpty()) {
                throw new IllegalArgumentException(onlyBs ? "stops that make no sense" : "a schedule without stops");
            }
            String days = bs.columns(22, 28);
            if (!days.matches("[01]{7}")) {
                throw new IllegalArgumentException("days run: '" + days + "'");
            }
            return new TimetableRecord(
                    header,
                    transaction,
                    bs.columns(4, 9),
                    LocalDate.parse(bs.columns(10, 15), YYMMDD),
                    LocalDate.parse(bs.columns(16, 21), YYMMDD),
                    days,
                    bs.columns(33, 40).strip(),
                    stp,
                    lines.size() == 1
                            ? Optional.empty()
                            : Optional.of(lines.get(1).columns(12, 13)),
                    List.copyOf(stops));
        } catch (DateTimeException unreadable) {
            throw new IllegalArgumentException(unreadable.getMessage(), unreadable);
        }
    }

    private static Stop stop(Line line) {
        String tiploc = line.columns(3, 10).strip();
        return switch (line.type()) {
            case "LO" -> new Stop(tiploc, Optional.empty(), Optional.of(time(line.columns(11, 15))), Optional.empty());
            case "LT" -> new Stop(tiploc, Optional.of(time(line.columns(11, 15))), Optional.empty(), Optional.empty());
            default -> {
                Optional<LocalTime> arrival = optionalTime(line.columns(11, 15));
                Optional<LocalTime> departure = optionalTime(line.columns(16, 20));
                Optional<LocalTime> pass = optionalTime(line.columns(21, 25));
                if (arrival.isPresent() != departure.isPresent() || arrival.isPresent() == pass.isPresent()) {
                    throw new IllegalArgumentException(tiploc + " needs an arrival and a departure, or a passing time");
                }
                yield new Stop(tiploc, arrival, departure, pass);
            }
        };
    }

    private static Optional<LocalTime> optionalTime(String field) {
        return field.isBlank() ? Optional.empty() : Optional.of(time(field));
    }

    /** {@code HHMM} and a half-minute flag. Dropping the flag is the classic mistake with this format. */
    private static LocalTime time(String field) {
        if (!field.matches("[0-9]{4}[H ]")) {
            throw new IllegalArgumentException("not a time: '" + field + "'");
        }
        return LocalTime.of(
                Integer.parseInt(field.substring(0, 2)),
                Integer.parseInt(field.substring(2, 4)),
                field.charAt(4) == 'H' ? 30 : 0);
    }
}
