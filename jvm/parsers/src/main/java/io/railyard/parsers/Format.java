package io.railyard.parsers;

import java.util.Locale;

/** The file formats we read. Several formats can feed the same domain. */
public enum Format {
    CIF("timetables", new CifParser()),
    TAF_XML("wagon_events", new TafXmlParser()),
    PARTNER_B_CSV("wagon_events", PartnerBMovements.PARSER),
    DELAY_CSV("delay_reports", DelayReport.PARSER);

    private final String domain;
    private final FileParser<?> parser;

    Format(String domain, FileParser<?> parser) {
        this.domain = domain;
        this.parser = parser;
    }

    /** The landing track and bronze table: {@code landing.<domain>}, {@code bronze.<domain>}. */
    public String domain() {
        return domain;
    }

    /** Has no state, so one is enough for all threads. */
    public FileParser<?> parser() {
        return parser;
    }

    /** {@code taf_xml}, as in the file registry. */
    @Override
    public String toString() {
        return name().toLowerCase(Locale.ROOT);
    }

    /** The reverse of {@link #toString()}. */
    public static Format of(String text) {
        return valueOf(text.toUpperCase(Locale.ROOT));
    }
}
