package io.railyard.sim.publish;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

/** Where the ground truth goes. Not a feed: no pipeline may read it. */
@FunctionalInterface
public interface TruthStore {

    /** Creates or replaces a file. The name may contain folders. */
    void put(String name, byte[] content) throws IOException;

    /** On disk, for the golden data. */
    static TruthStore directory(Path root) {
        return (name, content) -> {
            Path file = root.resolve(name);
            Files.createDirectories(file.getParent());
            Files.write(file, content);
        };
    }

    /** In a bucket of its own, which no pipeline has a reason to read. */
    static TruthStore s3(URI endpoint, String accessKey, String secretKey, String bucket) {
        return (name, content) -> {
            try (S3Client s3 = S3Client.builder()
                    .endpointOverride(endpoint)
                    .region(Region.US_EAST_1)
                    .forcePathStyle(true)
                    .httpClientBuilder(UrlConnectionHttpClient.builder())
                    .credentialsProvider(
                            StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKey, secretKey)))
                    .build()) {
                s3.putObject(request -> request.bucket(bucket).key(name), RequestBody.fromBytes(content));
            } catch (SdkException refused) {
                throw new IOException("cannot store " + name + " in " + bucket + ": " + refused.getMessage(), refused);
            }
        };
    }
}
