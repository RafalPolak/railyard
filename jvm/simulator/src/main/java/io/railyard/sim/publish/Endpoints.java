package io.railyard.sim.publish;

import io.railyard.sim.feed.Target;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.Map;

/** Knows where each target lives. */
public interface Endpoints {

    /** Logs in. Whoever gets the publisher has to close it. */
    Publisher connect(Target target) throws IOException;

    /** Where the right answers go. */
    TruthStore truth();

    /** One directory per target, and one for the truth. */
    static Endpoints directory(Path root) {
        return new Endpoints() {
            @Override
            public Publisher connect(Target target) throws IOException {
                Path home = root.resolve(target.toString());
                return switch (target) {
                    case KAFKA -> new ItemLog(home.resolve("messages.jsonl"));
                    case TMS -> new ItemLog(home.resolve("rows.jsonl"));
                    case WEATHER -> new ItemLog(home.resolve("mappings.jsonl"));
                    default -> new FilePublisher(new LocalFiles(home));
                };
            }

            @Override
            public TruthStore truth() {
                return TruthStore.directory(root.resolve("truth"));
            }
        };
    }

    /** The servers named by environment variables, as set in compose.yaml. */
    static Endpoints fromEnvironment(Map<String, String> environment) {
        return new Endpoints() {
            @Override
            public Publisher connect(Target target) throws IOException {
                return switch (target) {
                    case REGISTRY -> ftp("registry", "FTP_REGISTRY_PASSWORD");
                    case FTP_A -> ftp("partner_a", "FTP_PARTNER_A_PASSWORD");
                    case FTP_B -> ftp("partner_b", "FTP_PARTNER_B_PASSWORD");
                    case SFTP -> {
                        URI server = URI.create(setting("SIM_SFTP_URL"));
                        yield new FilePublisher(new SftpFiles(
                                server.getHost(),
                                server.getPort(),
                                "infra_manager",
                                setting("SFTP_INFRA_MANAGER_PASSWORD"),
                                setting("SIM_SFTP_KNOWN_HOSTS")));
                    }
                    case KAFKA -> KafkaPublisher.connect(setting("SIM_KAFKA_BOOTSTRAP"));
                    case TMS ->
                        DatabasePublisher.connect(setting("SIM_TMS_URL"), "tms", setting("LEGACY_TMS_PASSWORD"));
                    case WEATHER -> WeatherPublisher.connect(URI.create(setting("SIM_WEATHER_URL")));
                };
            }

            @Override
            public TruthStore truth() {
                return TruthStore.s3(
                        URI.create(setting("SIM_S3_URL")),
                        setting("S3_ACCESS_KEY"),
                        setting("S3_SECRET_KEY"),
                        setting("SIM_TRUTH_BUCKET"));
            }

            private Publisher ftp(String user, String passwordSetting) throws IOException {
                URI server = URI.create(setting("SIM_FTP_URL"));
                return new FilePublisher(
                        new FtpFiles(server.getHost(), server.getPort(), user, setting(passwordSetting)));
            }

            private String setting(String name) {
                String value = environment.get(name);
                if (value == null) {
                    throw new IllegalStateException("environment variable " + name + " is not set");
                }
                return value;
            }
        };
    }
}
