package io.railyard.sim.publish;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.railyard.sim.feed.FeedItem.Handover;
import io.railyard.sim.feed.FeedItem.RemoteFile;
import io.railyard.sim.feed.Target;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.ftpserver.FtpServer;
import org.apache.ftpserver.FtpServerFactory;
import org.apache.ftpserver.ftplet.FtpException;
import org.apache.ftpserver.listener.ListenerFactory;
import org.apache.ftpserver.usermanager.impl.BaseUser;
import org.apache.ftpserver.usermanager.impl.WritePermission;
import org.apache.sshd.common.config.keys.PublicKeyEntry;
import org.apache.sshd.common.file.virtualfs.VirtualFileSystemFactory;
import org.apache.sshd.common.keyprovider.KeyPairProvider;
import org.apache.sshd.server.SshServer;
import org.apache.sshd.server.keyprovider.SimpleGeneratorHostKeyProvider;
import org.apache.sshd.sftp.server.SftpSubsystemFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The same agreement with the reader must hold on every kind of server, so the real protocols run in process. */
class FilePublisherTest {

    @TempDir
    private Path root;

    private final List<Runnable> stops = new ArrayList<>();

    @AfterEach
    void stopServers() {
        stops.forEach(Runnable::run);
    }

    private static RemoteFile file(String path, String content, Handover handover) {
        return new RemoteFile(Target.FTP_A, path, content.getBytes(StandardCharsets.UTF_8), handover, Instant.EPOCH);
    }

    private int startFtp(boolean writable) throws FtpException {
        FtpServerFactory factory = new FtpServerFactory();
        ListenerFactory listener = new ListenerFactory();
        listener.setServerAddress("127.0.0.1");
        listener.setPort(0);
        factory.addListener("default", listener.createListener());
        for (String name : List.of("partner_a", "partner_b", "registry")) {
            BaseUser user = new BaseUser();
            user.setName(name);
            user.setPassword("secret");
            user.setHomeDirectory(root.toString());
            user.setAuthorities(writable ? List.of(new WritePermission()) : List.of());
            factory.getUserManager().save(user);
        }
        FtpServer server = factory.createServer();
        server.start();
        stops.add(server::stop);
        return factory.getListener("default").getPort();
    }

    private SshServer startSftp() throws IOException {
        SshServer server = SshServer.setUpDefaultServer();
        server.setHost("127.0.0.1");
        SimpleGeneratorHostKeyProvider key = new SimpleGeneratorHostKeyProvider();
        key.setAlgorithm("EC");
        key.setKeySize(256);
        server.setKeyPairProvider(key);
        server.setPasswordAuthenticator((user, password, session) -> password.equals("secret"));
        server.setSubsystemFactories(List.of(new SftpSubsystemFactory()));
        server.setFileSystemFactory(new VirtualFileSystemFactory(root));
        server.start();
        stops.add(() -> {
            try {
                server.stop(true);
            } catch (IOException ignored) {
                // The test is over
            }
        });
        return server;
    }

    private String knownHosts(SshServer server) throws Exception {
        KeyPairProvider keys = server.getKeyPairProvider();
        String key =
                PublicKeyEntry.toString(keys.loadKeys(null).iterator().next().getPublic());
        Path file = Files.createTempFile("known", "hosts");
        Files.writeString(file, "[127.0.0.1]:%d %s%n".formatted(server.getPort(), key));
        return file.toString();
    }

    private Map<String, String> tree() throws IOException {
        Map<String, String> found = new HashMap<>();
        try (Stream<Path> files = Files.walk(root)) {
            for (Path file : files.filter(Files::isRegularFile).toList()) {
                found.put(root.relativize(file).toString().replace('\\', '/'), Files.readString(file));
            }
        }
        return found;
    }

    /** Publishes twice, because the same scenario may be dispatched again. */
    private void publishesByTheRules(Publisher first, Publisher second) throws IOException {
        for (Publisher publisher : List.of(first, second)) {
            try (publisher) {
                publisher.publish(file("outbox/plain.csv", "one", Handover.PLAIN));
                publisher.publish(file("outbox/marked.xml", "two", Handover.MARKER));
                publisher.publish(file("outbox/renamed.cif", "three", Handover.RENAME));
            }
            assertThat(tree())
                    .isEqualTo(Map.of(
                            "outbox/plain.csv", "one",
                            "outbox/marked.xml", "two",
                            "outbox/marked.xml.done", "",
                            "outbox/renamed.cif", "three"));
        }
    }

    @Test
    void local() throws IOException {
        publishesByTheRules(new FilePublisher(new LocalFiles(root)), new FilePublisher(new LocalFiles(root)));
    }

    @Test
    void ftp() throws Exception {
        Map<String, String> settings = Map.of(
                "SIM_FTP_URL", "ftp://127.0.0.1:" + startFtp(true),
                "FTP_PARTNER_A_PASSWORD", "secret",
                "FTP_PARTNER_B_PASSWORD", "secret",
                "FTP_REGISTRY_PASSWORD", "secret");
        Endpoints endpoints = Endpoints.fromEnvironment(settings);
        publishesByTheRules(endpoints.connect(Target.FTP_A), endpoints.connect(Target.FTP_B));
        try (Publisher registry = endpoints.connect(Target.REGISTRY)) {
            registry.publish(file("ref/x.csv", "ref", Handover.PLAIN));
        }
        assertThat(tree()).containsEntry("ref/x.csv", "ref");
    }

    @Test
    void sftp() throws Exception {
        SshServer server = startSftp();
        Endpoints endpoints = Endpoints.fromEnvironment(Map.of(
                "SIM_SFTP_URL",
                "sftp://127.0.0.1:" + server.getPort(),
                "SFTP_INFRA_MANAGER_PASSWORD",
                "secret",
                "SIM_SFTP_KNOWN_HOSTS",
                knownHosts(server)));
        publishesByTheRules(endpoints.connect(Target.SFTP), endpoints.connect(Target.SFTP));
    }

    @Test
    void ftpProblemsAreErrorsWithTheAnswerOfTheServer() throws Exception {
        int port = startFtp(false);
        assertThatThrownBy(() -> new FtpFiles("127.0.0.1", port, "partner_a", "wrong"))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("login as partner_a failed: 530");
        try (FtpFiles readOnly = new FtpFiles("127.0.0.1", port, "partner_a", "secret")) {
            assertThatThrownBy(() -> readOnly.write("x", new byte[1])).hasMessageContaining("upload of x failed: 5");
            assertThatThrownBy(() -> readOnly.rename("x", "y")).hasMessageContaining("rename to y failed: 5");
        }
    }

    @Test
    void sftpProblemsAreErrors() throws Exception {
        SshServer server = startSftp();
        String known = knownHosts(server);
        assertThatThrownBy(() -> new SftpFiles("127.0.0.1", server.getPort(), "infra_manager", "wrong", known))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("SFTP connection to 127.0.0.1 failed");
        try (SftpFiles remote = new SftpFiles("127.0.0.1", server.getPort(), "infra_manager", "secret", known)) {
            assertThatThrownBy(() -> remote.write("missing/x", new byte[1]))
                    .hasMessageContaining("upload of missing/x");
            assertThatThrownBy(() -> remote.rename("a", "b")).hasMessageContaining("rename to b failed");
        }
    }

    @Test
    void anUnknownSftpServerGetsNoPassword() throws Exception {
        SshServer server = startSftp();
        Path nobody = Files.createTempFile("known", "hosts");
        assertThatThrownBy(() ->
                        new SftpFiles("127.0.0.1", server.getPort(), "infra_manager", "secret", nobody.toString()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("reject HostKey");
    }

    @Test
    void aMissingSettingIsNamed() {
        Endpoints endpoints = Endpoints.fromEnvironment(Map.of());
        assertThatThrownBy(() -> endpoints.connect(Target.FTP_A)).hasMessageContaining("SIM_FTP_URL is not set");
        assertThatThrownBy(() -> endpoints.connect(Target.KAFKA)).hasMessageContaining("SIM_KAFKA_BOOTSTRAP");
        assertThatThrownBy(endpoints::truth).hasMessageContaining("SIM_S3_URL");
        assertThat(URI.create("ftp://ftp:21").getPort()).isEqualTo(21);
    }
}
