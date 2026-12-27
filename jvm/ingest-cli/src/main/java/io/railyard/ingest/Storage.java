package io.railyard.ingest;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;

/** Files by URI. */
interface Storage extends AutoCloseable {

    /** The content of a file. Whoever opens it has to close it. */
    InputStream open(URI uri) throws IOException;

    /** Creates or replaces a file. */
    void write(URI uri, byte[] content) throws IOException;

    @Override
    void close();

    /** {@code s3://bucket/key}. Credentials come from the usual AWS variables, the endpoint from LAKE_S3_ENDPOINT. */
    static Storage s3(Map<String, String> environment) {
        S3ClientBuilder builder = S3Client.builder()
                .region(Region.of(environment.getOrDefault("AWS_REGION", "us-east-1")))
                .httpClientBuilder(UrlConnectionHttpClient.builder());
        String endpoint = environment.get("LAKE_S3_ENDPOINT");
        if (endpoint != null) {
            builder.endpointOverride(URI.create(endpoint)).forcePathStyle(true);
        }
        S3Client client = builder.build();
        return new Storage() {
            @Override
            public InputStream open(URI uri) throws IOException {
                try {
                    return client.getObject(
                            request -> request.bucket(uri.getHost()).key(key(uri)));
                } catch (SdkException refused) {
                    throw new IOException("cannot read " + uri + ": " + refused.getMessage(), refused);
                }
            }

            @Override
            public void write(URI uri, byte[] content) throws IOException {
                try {
                    client.putObject(
                            request -> request.bucket(uri.getHost()).key(key(uri)), RequestBody.fromBytes(content));
                } catch (SdkException refused) {
                    throw new IOException("cannot write " + uri + ": " + refused.getMessage(), refused);
                }
            }

            @Override
            public void close() {
                client.close();
            }

            private static String key(URI uri) {
                return uri.getPath().substring(1);
            }
        };
    }

    /** {@code file:///...}, for tests and for a look at files on disk. */
    static Storage local() {
        return new Storage() {
            @Override
            public InputStream open(URI uri) throws IOException {
                return Files.newInputStream(Path.of(uri));
            }

            @Override
            public void write(URI uri, byte[] content) throws IOException {
                Files.write(Path.of(uri), content);
            }

            @Override
            public void close() {
                // Nothing is open
            }
        };
    }
}
