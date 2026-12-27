package io.railyard.ingest;

import io.railyard.parsers.ContractViolation;
import io.railyard.parsers.Format;
import io.railyard.parsers.ParseResult;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URL;
import java.util.stream.Stream;
import javax.xml.XMLConstants;
import javax.xml.transform.stream.StreamSource;
import javax.xml.validation.Schema;
import javax.xml.validation.SchemaFactory;
import org.xml.sax.SAXException;

/**
 * Reads a file from start to end and tells whether it keeps its contract. Bad records are counted, not judged: they are
 * rejected one by one later. Only a file that is broken as a whole is turned away here.
 */
final class Validator {

    /** Records in the file, and how many of them cannot be used. */
    record Counts(long records, long rejects) {}

    private final Storage storage;
    private final Schema tafSchema;

    Validator(Storage storage) {
        this.storage = storage;
        this.tafSchema = schema("/contracts/taf/wagon-movement-1.0.xsd");
    }

    /** @throws ContractViolation if the file as a whole is broken */
    Counts validate(URI uri, Format format, String schemaVersion) throws IOException {
        Counts counts;
        try (InputStream file = storage.open(uri);
                Stream<? extends ParseResult<?>> results = format.parser().parse(file)) {
            counts = results.map(result -> result instanceof ParseResult.Rejected ? new Counts(1, 1) : new Counts(1, 0))
                    .reduce(new Counts(0, 0), (a, b) -> new Counts(a.records + b.records, a.rejects + b.rejects));
        }
        // After the parser, because "it stops in the middle" says more than "the schema is violated".
        if (format == Format.TAF_XML) {
            checkSchema(uri, schemaVersion);
        }
        return counts;
    }

    private void checkSchema(URI uri, String version) throws IOException {
        if (!version.equals("1.0")) {
            throw new ContractViolation(
                    ContractViolation.Code.MALFORMED, "there is no agreement about version " + version);
        }
        try (InputStream file = storage.open(uri)) {
            tafSchema.newValidator().validate(new StreamSource(file));
        } catch (SAXException violated) {
            throw new ContractViolation(ContractViolation.Code.MALFORMED, violated.getMessage());
        }
    }

    private static Schema schema(String resource) {
        URL xsd = Validator.class.getResource(resource);
        try {
            SchemaFactory factory = SchemaFactory.newInstance(XMLConstants.W3C_XML_SCHEMA_NS_URI);
            factory.setProperty(XMLConstants.ACCESS_EXTERNAL_DTD, "");
            return factory.newSchema(xsd);
        } catch (SAXException broken) {
            throw new IllegalStateException("cannot use " + resource, broken);
        }
    }
}
