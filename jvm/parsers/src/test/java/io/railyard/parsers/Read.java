package io.railyard.parsers;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/** Short ways to run a parser in a test. */
final class Read {

    private Read() {}

    static <T> List<ParseResult<T>> all(FileParser<T> parser, byte[] content) {
        return parser.parse(new ByteArrayInputStream(content)).toList();
    }

    static <T> List<ParseResult<T>> all(FileParser<T> parser, String content) {
        return all(parser, content.getBytes(StandardCharsets.UTF_8));
    }

    static <T> T only(FileParser<T> parser, String content, Charset charset) {
        List<ParseResult<T>> results = all(parser, content.getBytes(charset));
        if (results.size() == 1 && results.getFirst() instanceof ParseResult.Parsed<T> parsed) {
            return parsed.value();
        }
        throw new AssertionError("expected one good record: " + results);
    }

    static byte[] sample(String path) throws IOException {
        return Files.readAllBytes(Path.of("../../contracts/samples").resolve(path));
    }
}
