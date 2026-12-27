package io.railyard.sim.feed;

import java.nio.charset.Charset;
import java.util.Arrays;

/** Builds a CSV file whose values never need quoting. */
final class Csv {

    private final String delimiter;
    private final String lineEnd;
    private final StringBuilder text = new StringBuilder();
    private int rows = -1;

    Csv(String delimiter, String lineEnd, String... header) {
        this.delimiter = delimiter;
        this.lineEnd = lineEnd;
        row((Object[]) header);
    }

    /** Adds a line. A value that would need quoting is a mistake of whoever has called this. */
    Csv row(Object... values) {
        String[] cells = Arrays.stream(values).map(String::valueOf).toArray(String[]::new);
        for (String cell : cells) {
            if (cell.contains(delimiter) || cell.contains("\"") || cell.contains("\n")) {
                throw new IllegalArgumentException("needs quoting: " + cell);
            }
        }
        text.append(String.join(delimiter, cells)).append(lineEnd);
        rows++;
        return this;
    }

    /** Without the header. */
    int rows() {
        return rows;
    }

    /** The file, in the encoding that was agreed with its reader. */
    byte[] bytes(Charset charset) {
        return text.toString().getBytes(charset);
    }
}
