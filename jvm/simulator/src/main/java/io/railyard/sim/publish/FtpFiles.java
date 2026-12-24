package io.railyard.sim.publish;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.time.Duration;
import org.apache.commons.net.ftp.FTP;
import org.apache.commons.net.ftp.FTPClient;

/** FTP in passive mode, which is what works through containers and firewalls. */
final class FtpFiles implements RemoteFiles {

    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    private final FTPClient client = new FTPClient();

    FtpFiles(String host, int port, String user, String password) throws IOException {
        client.setConnectTimeout((int) TIMEOUT.toMillis());
        client.setDefaultTimeout((int) TIMEOUT.toMillis());
        client.setDataTimeout(TIMEOUT);
        client.connect(host, port);
        try {
            check(client.login(user, password), "login as " + user);
            client.enterLocalPassiveMode();
            check(client.setFileType(FTP.BINARY_FILE_TYPE), "binary mode");
        } catch (IOException refused) {
            client.disconnect();
            throw refused;
        }
    }

    @Override
    public void ensureDirectory(String path) throws IOException {
        // The server answers the same for "exists" and "not allowed"; the write that follows tells them apart.
        client.makeDirectory(path);
    }

    @Override
    public void write(String path, byte[] content) throws IOException {
        check(client.storeFile(path, new ByteArrayInputStream(content)), "upload of " + path);
    }

    @Override
    public void rename(String from, String to) throws IOException {
        // Whether RNTO may replace a file is up to the server, so make room and try again if it refuses.
        if (!client.rename(from, to)) {
            client.deleteFile(to);
            check(client.rename(from, to), "rename to " + to);
        }
    }

    @Override
    public void close() throws IOException {
        client.disconnect();
    }

    private void check(boolean done, String what) throws IOException {
        if (!done) {
            throw new IOException(
                    "FTP " + what + " failed: " + client.getReplyString().strip());
        }
    }
}
