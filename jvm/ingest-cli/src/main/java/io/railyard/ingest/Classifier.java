package io.railyard.ingest;

import io.railyard.parsers.ContractViolation;
import io.railyard.parsers.CsvParser;
import io.railyard.parsers.DelayReport;
import io.railyard.parsers.Format;
import io.railyard.parsers.PartnerBMovements;
import io.railyard.parsers.TafXmlParser;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Recognises a file by its first bytes. A chain of sniffers, each of which knows one format; the first that is sure
 * wins. The file name plays no part, because names are the first thing a partner changes.
 */
final class Classifier {

    /** Enough for the longest header, and little to download. */
    static final int HEAD_BYTES = 4096;

    /** What a file is. The version comes from the file itself, if the format has one. */
    record Classification(Format format, String schemaVersion) {}

    /** What the start of a file looks like. Latin-1 maps every byte to a character, so this never fails. */
    private record Head(String text) {

        /** Empty if the file has none. */
        String firstLine() {
            return text.lines().findFirst().orElse("");
        }
    }

    private static final Pattern TAF_ROOT = Pattern.compile(
            "<" + TafXmlParser.ROOT + "\\s[^>]*xmlns=\"" + TafXmlParser.NAMESPACE + "([0-9]+\\.[0-9]+)\"");

    private static final List<Function<Head, Optional<Classification>>> SNIFFERS = List.of(
            Classifier::cif,
            Classifier::taf,
            head -> csv(head, PartnerBMovements.PARSER, Format.PARTNER_B_CSV),
            head -> csv(head, DelayReport.PARSER, Format.DELAY_CSV));

    private Classifier() {}

    /** @throws ContractViolation if the file is empty or nobody recognises it */
    static Classification classify(byte[] start) {
        if (start.length == 0) {
            throw new ContractViolation(ContractViolation.Code.EMPTY, "the file is empty");
        }
        Head head = new Head(new String(start, StandardCharsets.ISO_8859_1));
        return SNIFFERS.stream()
                .flatMap(sniffer -> sniffer.apply(head).stream())
                .findFirst()
                .orElseThrow(() ->
                        new ContractViolation(ContractViolation.Code.UNRECOGNISED, "starts with: " + excerpt(head)));
    }

    private static Optional<Classification> cif(Head head) {
        return head.text.startsWith("HD") && head.firstLine().length() == 80
                ? Optional.of(new Classification(Format.CIF, "1.0"))
                : Optional.empty();
    }

    private static Optional<Classification> taf(Head head) {
        Matcher root = TAF_ROOT.matcher(head.text);
        return root.find() ? Optional.of(new Classification(Format.TAF_XML, root.group(1))) : Optional.empty();
    }

    private static Optional<Classification> csv(Head head, CsvParser<?> parser, Format format) {
        return parser.recognises(head.firstLine()) ? Optional.of(new Classification(format, "1.0")) : Optional.empty();
    }

    private static String excerpt(Head head) {
        String line = head.firstLine().replaceAll("[^ -~]", "?");
        return line.substring(0, Math.min(60, line.length()));
    }
}
