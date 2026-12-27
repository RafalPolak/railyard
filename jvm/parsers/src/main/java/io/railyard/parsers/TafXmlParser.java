package io.railyard.parsers;

import io.railyard.domain.DataError;
import io.railyard.domain.TrainUid;
import io.railyard.domain.WagonEvent;
import java.io.InputStream;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Spliterators;
import java.util.function.Consumer;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;

/**
 * Partner A: TAF-inspired XML, read as a stream of {@code WagonMovement} elements. Elements it does not know are
 * ignored, so a partner can add some without breaking us.
 */
public final class TafXmlParser implements FileParser<WagonMovement> {

    public static final String NAMESPACE = "urn:railyard:taf:wagon-movement:";
    public static final String ROOT = "WagonMovementMessage";
    private static final String RECORD = "WagonMovement";
    /** No real value comes near this. Without a limit, a value that never ends would fill the memory. */
    private static final int MOST_CHARACTERS = 10_000;

    /** Without DTDs, so that a file cannot make us read other files or expand itself to gigabytes. */
    static XMLInputFactory secureFactory() {
        XMLInputFactory factory = XMLInputFactory.newDefaultFactory();
        factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
        factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
        return factory;
    }

    @Override
    public Stream<ParseResult<WagonMovement>> parse(InputStream file) {
        return StreamSupport.stream(new Records(file), false);
    }

    private static final class Records extends Spliterators.AbstractSpliterator<ParseResult<WagonMovement>> {

        private final XMLStreamReader xml;
        private long offset;

        private Records(InputStream file) {
            super(Long.MAX_VALUE, ORDERED | NONNULL);
            try {
                xml = secureFactory().createXMLStreamReader(file);
                xml.nextTag();
            } catch (XMLStreamException broken) {
                throw violation(broken);
            }
            if (!xml.getLocalName().equals(ROOT)) {
                throw new ContractViolation(
                        ContractViolation.Code.MALFORMED, "the root element is " + xml.getLocalName());
            }
        }

        @Override
        public boolean tryAdvance(Consumer<? super ParseResult<WagonMovement>> action) {
            try {
                while (xml.hasNext()) {
                    if (xml.next() == XMLStreamConstants.START_ELEMENT
                            && xml.getLocalName().equals(RECORD)) {
                        Map<String, String> fields = leaves();
                        offset++;
                        action.accept(ParseResult.of(
                                offset,
                                fields.toString(),
                                DataError.check(DataError.Reason.INVALID_FIELD, () -> movement(fields))));
                        return true;
                    }
                }
                return false;
            } catch (XMLStreamException broken) {
                throw violation(broken);
            }
        }

        /** The text of every element without children below the current one. */
        private Map<String, String> leaves() throws XMLStreamException {
            Map<String, String> fields = new HashMap<>();
            StringBuilder text = new StringBuilder();
            int depth = 1;
            while (depth > 0) {
                switch (xml.next()) {
                    case XMLStreamConstants.START_ELEMENT -> {
                        depth++;
                        text.setLength(0);
                    }
                    case XMLStreamConstants.CHARACTERS -> {
                        text.append(xml.getText());
                        if (text.length() > MOST_CHARACTERS) {
                            int line = xml.getLocation().getLineNumber();
                            throw new ContractViolation(
                                    ContractViolation.Code.MALFORMED, "a value in line " + line + " does not end");
                        }
                    }
                    case XMLStreamConstants.END_ELEMENT -> {
                        depth--;
                        if (!text.isEmpty()) {
                            fields.put(xml.getLocalName(), text.toString().strip());
                            text.setLength(0);
                        }
                    }
                    default -> {
                        // Comments and the like
                    }
                }
            }
            return fields;
        }

        /** A file that ends too early is the everyday case, and the fix is another: send it again. */
        private static ContractViolation violation(XMLStreamException broken) {
            boolean endedEarly =
                    String.valueOf(broken.getMessage()).contains("must start and end within the same entity");
            return new ContractViolation(
                    endedEarly ? ContractViolation.Code.TRUNCATED : ContractViolation.Code.MALFORMED,
                    String.valueOf(broken.getMessage()));
        }
    }

    private static WagonMovement movement(Map<String, String> fields) {
        String train = fields.get("OperationalTrainNumber");
        String track = fields.get("ClassificationTrack");
        try {
            return new WagonMovement(
                    required(fields, "WagonNumberFreight"),
                    WagonEvent.Type.valueOf(required(fields, "EventType")),
                    "TAF",
                    required(fields, "CountryCodeISO") + required(fields, "LocationPrimaryCode"),
                    time(required(fields, "EventDateTime")),
                    train == null
                            ? Optional.empty()
                            : Optional.of(
                                    new TrainUid(train, LocalDate.parse(required(fields, "OriginDepartureDate")))),
                    track == null ? OptionalInt.empty() : OptionalInt.of(Integer.parseInt(track)),
                    time(required(fields, "ReportedDateTime")));
        } catch (DateTimeException | NoSuchElementException unreadable) {
            throw new IllegalArgumentException(unreadable.getMessage(), unreadable);
        }
    }

    private static EventTime time(String text) {
        return new EventTime.Exact(OffsetDateTime.parse(text).toInstant());
    }

    private static String required(Map<String, String> fields, String name) {
        String value = fields.get(name);
        if (value == null) {
            throw new NoSuchElementException(name + " is missing");
        }
        return value;
    }
}
