package io.railyard.parsers;

import java.io.InputStream;
import java.util.stream.Stream;

/** Reads one file format. The stream is lazy, so a file of any size needs little memory. */
@FunctionalInterface
public interface FileParser<T> {

    /**
     * @throws ContractViolation now or while the stream is read, if the file as a whole is broken. Records that came
     *     before must be thrown away
     */
    Stream<ParseResult<T>> parse(InputStream file);
}
