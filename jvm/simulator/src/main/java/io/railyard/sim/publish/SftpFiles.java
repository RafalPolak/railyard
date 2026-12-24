package io.railyard.sim.publish;

import com.jcraft.jsch.ChannelSftp;
import com.jcraft.jsch.JSch;
import com.jcraft.jsch.JSchException;
import com.jcraft.jsch.Session;
import com.jcraft.jsch.SftpException;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

/** SFTP. The host key must be in the known_hosts file: a server that cannot prove who it is gets nothing. */
final class SftpFiles implements RemoteFiles {

    private static final int TIMEOUT_MS = 15_000;

    private final Session session;
    private final ChannelSftp channel;

    SftpFiles(String host, int port, String user, String password, String knownHosts) throws IOException {
        try {
            JSch ssh = new JSch();
            ssh.setKnownHosts(knownHosts);
            session = ssh.getSession(user, host, port);
            session.setPassword(password.getBytes(StandardCharsets.UTF_8));
            session.setConfig("StrictHostKeyChecking", "yes");
            session.connect(TIMEOUT_MS);
            channel = (ChannelSftp) session.openChannel("sftp");
            channel.connect(TIMEOUT_MS);
        } catch (JSchException refused) {
            throw new IOException("SFTP connection to " + host + " failed: " + refused.getMessage(), refused);
        }
    }

    @Override
    public void ensureDirectory(String path) throws IOException {
        try {
            channel.stat(path);
        } catch (SftpException missing) {
            attempt("creation of " + path, () -> channel.mkdir(path));
        }
    }

    @Override
    public void write(String path, byte[] content) throws IOException {
        attempt("upload of " + path, () -> channel.put(new ByteArrayInputStream(content), path));
    }

    @Override
    public void rename(String from, String to) throws IOException {
        attempt("rename to " + to, () -> channel.rename(from, to));
    }

    @Override
    public void close() {
        session.disconnect();
    }

    private interface Operation {
        void run() throws SftpException;
    }

    private static void attempt(String what, Operation operation) throws IOException {
        try {
            operation.run();
        } catch (SftpException failed) {
            throw new IOException("SFTP " + what + " failed: " + failed.getMessage(), failed);
        }
    }
}
