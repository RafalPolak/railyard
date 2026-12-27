package io.railyard.parsers;

import io.railyard.domain.DataError;
import io.railyard.domain.Validation;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.util.List;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * A CSV format without quoting. Encoding, delimiter and line ending come from the contract and are never guessed: a
 * guess is right until the day it is not, and then nobody notices.
 *
 * @param columns the exact header line
 * @param record turns the cells of a line into a value; an {@link IllegalArgumentException} rejects the line
 */
public record CsvParser<T>(
        Charset charset, String delimiter, String lineEnd, List<String> columns, Function<List<String>, T> record)
        implements FileParser<T> {

    /** No real line comes near this. Without a limit, a file without line ends would fill the memory. */
    private static final int MOST_CHARACTERS = 10_000;

    /** Whether a file starts like this format. */
    public boolean recognises(String firstLine) {
        return firstLine.equals(String.join(delimiter, columns));
    }

    @Override
    public Stream<ParseResult<T>> parse(InputStream file) {
        // A decoder of its own reports broken input. The usual constructor would replace it without a word.
        Lines lines = new Lines(new InputStreamReader(file, charset.newDecoder()), lineEnd);
        String header = lines.next();
        if (header == null) {
            throw new ContractViolation(ContractViolation.Code.EMPTY, "not even a header");
        }
        if (!recognises(header)) {
            throw new ContractViolation(ContractViolation.Code.MALFORMED, "unexpected header: " + header);
        }
        return StreamSupport.stream(
                new Spliterators.AbstractSpliterator<ParseResult<T>>(
                        Long.MAX_VALUE, Spliterator.ORDERED | Spliterator.NONNULL) {
                    private long number = 1;

                    @Override
                    public boolean tryAdvance(Consumer<? super ParseResult<T>> action) {
                        String line = lines.next();
                        if (line == null) {
                            return false;
                        }
                        number++;
                        action.accept(ParseResult.of(number, line, parseLine(line)));
                        return true;
                    }
                },
                false);
    }

    private Validation<DataError, T> parseLine(String line) {
        return DataError.check(DataError.Reason.INVALID_FIELD, () -> {
            List<String> cells = List.of(line.split(Pattern.quote(delimiter), -1));
            if (cells.size() != columns.size()) {
                throw new IllegalArgumentException(cells.size() + " cells instead of " + columns.size());
            }
            return record.apply(cells);
        });
    }

    /** Reads lines with exactly the agreed ending. The last line needs one too, or the end of the file is missing. */
    private static final class Lines {

        private final Reader reader;
        private final String lineEnd;

        private Lines(Reader reader, String lineEnd) {
            this.reader = new BufferedReader(reader);
            this.lineEnd = lineEnd;
        }

        /** The next line, or null at the end. */
        private String next() {
            StringBuilder line = new StringBuilder();
            try {
                for (int c = reader.read(); c >= 0; c = reader.read()) {
                    line.append((char) c);
                    if (c == '\n' && line.toString().endsWith(lineEnd)) {
                        return line.substring(0, line.length() - lineEnd.length());
                    }
                    if (line.length() > MOST_CHARACTERS) {
                        throw new ContractViolation(
                                ContractViolation.Code.MALFORMED, "a line without the agreed ending");
                    }
                }
            } catch (CharacterCodingException undecodable) {
                throw new ContractViolation(ContractViolation.Code.WRONG_ENCODING, undecodable.toString());
            } catch (IOException unreadable) {
                throw new UncheckedIOException(unreadable);
            }
            if (!line.isEmpty()) {
                throw new ContractViolation(
                        ContractViolation.Code.TRUNCATED,
                        "the last line has no end: " + line.toString().strip());
            }
            return null;
        }
    }
}
