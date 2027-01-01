/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.file.ftp.system;

import org.apache.seatunnel.connectors.seatunnel.file.ftp.config.FtpConf;
import org.apache.seatunnel.connectors.seatunnel.file.ftp.config.FtpFileBaseOptions;
import org.apache.seatunnel.connectors.seatunnel.file.ftp.config.FtpFileBaseOptions.FtpsMode;
import org.apache.seatunnel.connectors.seatunnel.file.hadoop.FileStatusListingSession;
import org.apache.seatunnel.connectors.seatunnel.file.hadoop.StreamingFileSystem;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.commons.net.ftp.FTP;
import org.apache.commons.net.ftp.FTPClient;
import org.apache.commons.net.ftp.FTPFile;
import org.apache.commons.net.ftp.FTPListParseEngine;
import org.apache.commons.net.ftp.FTPReply;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.classification.InterfaceStability;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.ParentNotDirectoryException;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.ftp.FTPException;
import org.apache.hadoop.fs.ftp.FTPInputStream;
import org.apache.hadoop.fs.permission.FsAction;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.util.Progressable;

import lombok.extern.slf4j.Slf4j;

import javax.net.ssl.SSLContext;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.net.ConnectException;
import java.net.URI;

/**
 * A {@link FileSystem} backed by an FTP client provided by <a
 * href="http://commons.apache.org/net/">Apache Commons Net</a>.
 */
@InterfaceAudience.Public
@InterfaceStability.Stable
@Slf4j
public class SeaTunnelFTPFileSystem extends FileSystem implements StreamingFileSystem {
    public static final Log LOG = LogFactory.getLog(SeaTunnelFTPFileSystem.class);

    public static final int DEFAULT_BUFFER_SIZE = 1024 * 1024;

    public static final int DEFAULT_BLOCK_SIZE = 4 * 1024;
    public static final String FS_FTP_USER_PREFIX = "fs.ftp.user.";
    public static final String FS_FTP_HOST = "fs.ftp.host";
    public static final String FS_FTP_HOST_PORT = "fs.ftp.host.port";
    public static final String FS_FTP_PASSWORD_PREFIX = "fs.ftp.password.";
    public static final String FS_FTP_CONNECTION_MODE = "fs.ftp.connection.mode";
    public static final String FS_FTP_REMOTE_VERIFICATION_ENABLED =
            "fs.ftp.remote.verification.enabled";
    public static final String FS_FTP_CONTROL_ENCODING = "fs.ftp.control.encoding";
    public static final String FS_FTP_CONTROL_TIMEOUT = "fs.ftp.control.timeout";

    public static final String E_SAME_DIRECTORY_ONLY = "only same directory renames are supported";

    private URI uri;
    // Trust roots are local to this filesystem and shared only by its own FTP connections.
    private FtpsMode ftpsMode;
    private SSLContext ftpsContext;

    /**
     * Return the protocol scheme for the FileSystem.
     *
     * <p>
     *
     * @return <code>ftp</code>
     */
    @Override
    public String getScheme() {
        return "ftp";
    }

    /**
     * Resolve credentials and initialize TLS once per filesystem, before any network operation can
     * send a login.
     */
    @Override
    public void initialize(URI uri, Configuration conf) throws IOException {
        super.initialize(uri, conf);
        // get host information from uri (overrides info in conf)
        String host = uri.getHost();
        host = (host == null) ? conf.get(FS_FTP_HOST, null) : host;
        if (host == null) {
            throw new IOException("Invalid host specified");
        }
        conf.set(FS_FTP_HOST, host);

        // get port information from uri, (overrides info in conf)
        int port = uri.getPort();
        port = (port == -1) ? FTP.DEFAULT_PORT : port;
        conf.setInt("fs.ftp.host.port", port);

        // get user/password information from URI (overrides info in conf)
        String userAndPassword = uri.getUserInfo();
        if (userAndPassword == null) {
            String user = conf.get("fs.ftp.user." + host, null);
            String password = conf.get("fs.ftp.password." + host, null);
            if (user == null || password == null) {
                throw new IOException("Invalid user/password specified");
            }
            userAndPassword = user + ":" + password;
        }
        String[] userPasswdInfo = userAndPassword.split(":", 2);
        conf.set(FS_FTP_USER_PREFIX + host, userPasswdInfo[0]);
        if (userPasswdInfo.length > 1) {
            conf.set(FS_FTP_PASSWORD_PREFIX + host, userPasswdInfo[1]);
        } else {
            conf.set(FS_FTP_PASSWORD_PREFIX + host, null);
        }
        ftpsMode = FtpsMode.valueOf(conf.get(FtpConf.FTPS_MODE, FtpsMode.NONE.name()));
        if (ftpsMode != FtpsMode.NONE) {
            ftpsContext = SecureFtpClient.createContext(conf.get(FtpConf.FTPS_CA_CERT_PATH));
        }
        setConf(conf);
        this.uri = uri;
    }

    /**
     * Connect to the FTP server using configuration parameters *
     *
     * @return An FTPClient instance
     * @throws IOException IOException
     */
    private FTPClient connect() throws IOException {
        Configuration conf = getConf();
        String host = conf.get(FS_FTP_HOST);
        FTPClient client =
                ftpsMode == FtpsMode.NONE
                        ? new FTPClient()
                        : new SecureFtpClient(ftpsMode == FtpsMode.IMPLICIT, ftpsContext, host);
        // Preserve the historical active default for plain FTP.
        String connectionMode =
                conf.get(FS_FTP_CONNECTION_MODE, FtpConnectionMode.ACTIVE_LOCAL.getMode());

        // Set control encoding BEFORE connecting - this is critical for special characters
        String controlEncoding = conf.get(FS_FTP_CONTROL_ENCODING, "UTF-8");
        client.setControlEncoding(controlEncoding);

        // Check if remote verification is enabled
        boolean remoteVerificationEnabled =
                conf.getBoolean(
                        FS_FTP_REMOTE_VERIFICATION_ENABLED,
                        FtpFileBaseOptions.FTP_REMOTE_VERIFICATION_ENABLED.defaultValue());
        client.setRemoteVerificationEnabled(remoteVerificationEnabled);

        int port = conf.getInt(FS_FTP_HOST_PORT, FTP.DEFAULT_PORT);
        String user = conf.get(FS_FTP_USER_PREFIX + host);
        String password = conf.get(FS_FTP_PASSWORD_PREFIX + host);

        // Bound the control channel reads. Without this a server that accepts the TCP connection
        // but never answers leaves the calling thread blocked forever, because the client default
        // read timeout is 0 (wait indefinitely).
        client.setDefaultTimeout(
                conf.getInt(
                        FS_FTP_CONTROL_TIMEOUT,
                        FtpFileBaseOptions.FTP_CONTROL_TIMEOUT.defaultValue()));

        // Everything from here on can fail with an exception while the socket is already open.
        // The caller only receives the client on success, so it cannot release it on the failure
        // path: without this catch, a timeout raised by the greeting or login read would leak a
        // connected control socket until the garbage collector runs.
        try {
            // Connect to the FTP server
            client.connect(host, port);
            int reply = client.getReplyCode();
            if (!FTPReply.isPositiveCompletion(reply)) {
                throw NetUtils.wrapException(
                        host,
                        port,
                        NetUtils.UNKNOWN_HOST,
                        0,
                        new ConnectException("Server response " + reply));
            }

            // Log in to the FTP server
            if (!client.login(user, password)) {
                throw new IOException(
                        String.format(
                                "Login failed on server - %s, port - %d as user '%s', reply code: %d",
                                host, port, user, client.getReplyCode()));
            }

            // RFC 4217 requires PBSZ before PROT. Reject failures before any listing or transfer.
            if (client instanceof SecureFtpClient) {
                SecureFtpClient secureClient = (SecureFtpClient) client;
                secureClient.execPBSZ(0);
                secureClient.execPROT("P");
            }

            // Set the file type to binary and buffer size
            if (!client.setFileType(FTP.BINARY_FILE_TYPE) && ftpsMode != FtpsMode.NONE) {
                throw new IOException(
                        "FTPS server refused binary mode, reply code " + client.getReplyCode());
            }
            client.setBufferSize(DEFAULT_BUFFER_SIZE);
            // Leave FTPS in stream mode so each transfer closes its own TLS data connection.
            if (ftpsMode == FtpsMode.NONE) {
                client.setFileTransferMode(FTP.BLOCK_TRANSFER_MODE);
            }

            // Set the connection mode
            setFsFtpConnectionMode(client, connectionMode);

            // Log successful connection information
            LOG.info(
                    String.format(
                            "Successfully connected to FTP server %s:%d in %s",
                            host, port, connectionMode));

            return client;
        } catch (IOException | RuntimeException e) {
            releaseQuietly(client, host, port);
            throw e;
        }
    }

    /**
     * Close a client whose handshake failed, without sending QUIT.
     *
     * <p>{@link #disconnect(FTPClient)} logs out first, which writes QUIT and waits for its reply
     * on the very control channel that just timed out. On a stalled server that wait costs another
     * {@code control_timeout}, so the failure this change is meant to surface promptly would take
     * twice as long. Closing the socket drops the connection immediately.
     */
    private void releaseQuietly(FTPClient client, String host, int port) {
        if (client == null) {
            return;
        }
        // Not gated on isConnected(): a connect() that failed after the socket was allocated
        // reports itself as not connected, yet still holds the descriptor. FTPClient.disconnect()
        // skips the QUIT when not connected and closes the socket either way.
        try {
            client.disconnect();
        } catch (IOException e) {
            LOG.warn(
                    String.format(
                            "Failed to close the FTP connection to %s:%d after a failed attempt",
                            host, port),
                    e);
        }
    }

    /**
     * Set FTP connection mode. *
     *
     * @param client FTPClient
     * @param mode mode
     */
    private void setFsFtpConnectionMode(FTPClient client, String mode) throws IOException {
        FtpConnectionMode connectionMode = FtpConnectionMode.fromMode(mode);
        switch (connectionMode) {
            case PASSIVE_LOCAL:
                client.enterLocalPassiveMode();
                LOG.info("Using passive mode for FTP connection");
                break;
            case ACTIVE_LOCAL:
                // Create a test directory to check if active mode is working
                String pathName = "/.ftptest" + System.currentTimeMillis();
                boolean created = false;
                try {
                    client.enterLocalActiveMode();
                    // test active mode is working or not
                    created = client.makeDirectory(pathName);
                    if (!created) {
                        LOG.warn("Active mode failed, switching to passive mode");
                        throw new IOException("FTP connection active mode test failed");
                    }

                    LOG.info("Using active mode for FTP connection");
                } catch (IOException e) {
                    // if active mode failed, switch to passive mode
                    client.enterLocalPassiveMode();
                    // update the connection mode to passive mode
                    getConf()
                            .set(FS_FTP_CONNECTION_MODE, FtpConnectionMode.PASSIVE_LOCAL.getMode());
                } finally {
                    // remove the test directory again, otherwise every connection leaves an
                    // empty directory behind on the server
                    if (created && !client.removeDirectory(pathName)) {
                        LOG.warn(
                                String.format(
                                        "Failed to remove FTP test directory %s, reply: %s",
                                        pathName, client.getReplyString().trim()));
                    }
                }
                break;
            default:
                log.warn(
                        "Unsupported FTP connection mode: " + mode,
                        " Using default FTP connection mode: "
                                + FtpConnectionMode.ACTIVE_LOCAL.getMode());
                client.enterLocalActiveMode();
                break;
        }
    }

    /**
     * Logout and disconnect the given FTPClient. *
     *
     * @param client FTPClient
     */
    void disconnect(FTPClient client) {
        if (client == null || !client.isConnected()) {
            return;
        }

        try {
            boolean logoutSuccess = client.logout();
            if (!logoutSuccess) {
                LOG.warn(
                        "Logout failed while disconnecting, error code - " + client.getReplyCode());
            }
        } catch (IOException e) {
            // Some FTP servers close the control connection before responding to QUIT. The
            // preceding operation has already completed, so do not turn a successful operation
            // into a failure while releasing the connection.
            LOG.warn("Failed to logout from FTP server while disconnecting", e);
        } finally {
            if (client.isConnected()) {
                try {
                    client.disconnect();
                } catch (IOException e) {
                    LOG.warn("Failed to disconnect from FTP server", e);
                }
            }
        }
    }

    /**
     * Resolve against given working directory. *
     *
     * @param workDir workDir
     * @param path path
     * @return Path
     */
    private Path makeAbsolute(Path workDir, Path path) {
        if (path.isAbsolute()) {
            String filePath = path.toUri().getPath();
            if (filePath.equals("/")) {
                return workDir;
            }
            if (filePath.startsWith(workDir.toUri().getPath())) {
                return path;
            }
            // delete '/'
            return new Path(workDir, filePath.substring(1));
        }
        return new Path(workDir, path);
    }

    /**
     * A transfer uses only the basename. A rejected CWD must not redirect an FTPS transfer to a
     * file of the same name in the previous directory.
     */
    private void enterTransferDirectory(FTPClient client, Path parent) throws IOException {
        if (!client.changeWorkingDirectory(parent.toUri().getPath()) && ftpsMode != FtpsMode.NONE) {
            throw new IOException(
                    "FTPS CWD failed for "
                            + mask(parent)
                            + ", reply code "
                            + client.getReplyCode());
        }
    }

    @Override
    public FSDataInputStream open(Path file, int bufferSize) throws IOException {
        FTPClient client = connect();
        try {
            return openTransfer(client, file, bufferSize);
        } catch (IOException | RuntimeException failure) {
            disconnect(client);
            throw failure;
        }
    }

    private FSDataInputStream openTransfer(FTPClient client, Path file, int bufferSize)
            throws IOException {
        Path workDir = new Path(client.printWorkingDirectory());
        Path absolute = makeAbsolute(workDir, file);
        FileStatus fileStat = getFileStatus(client, absolute);
        if (fileStat.isDirectory()) {
            throw new FileNotFoundException("Path " + file + " is a directory.");
        }
        client.allocate(bufferSize);
        Path parent = absolute.getParent();
        // Change to parent directory on the
        // server. Only then can we read the
        // file
        // on the server by opening up an InputStream. As a side effect the working
        // directory on the server is changed to the parent directory of the file.
        // The FTP client connection is closed when close() is called on the
        // FSDataInputStream.
        enterTransferDirectory(client, parent);
        InputStream is = client.retrieveFileStream(file.getName());
        FSDataInputStream fis = new FSDataInputStream(new FTPInputStream(is, client, statistics));
        if (!FTPReply.isPositivePreliminary(client.getReplyCode())) {
            // The ftpClient is an inconsistent state. Must close the stream
            // which in turn will logout and disconnect from FTP server
            fis.close();
            throw new IOException("Unable to open file: " + file + ", Aborting");
        }
        return fis;
    }

    /**
     * A stream obtained via this call must be closed before using other APIs of this class or else
     * the invocation will block.
     */
    @Override
    public FSDataOutputStream create(
            Path file,
            FsPermission permission,
            boolean overwrite,
            int bufferSize,
            short replication,
            long blockSize,
            Progressable progress)
            throws IOException {
        final FTPClient client = connect();
        try {
            return createTransfer(client, file, overwrite, bufferSize);
        } catch (IOException | RuntimeException failure) {
            disconnect(client);
            throw failure;
        }
    }

    private FSDataOutputStream createTransfer(
            FTPClient client, Path file, boolean overwrite, int bufferSize) throws IOException {
        Path workDir = new Path(client.printWorkingDirectory());
        Path absolute = makeAbsolute(workDir, file);
        FileStatus status;
        try {
            status = getFileStatus(client, file);
        } catch (FileNotFoundException fnfe) {
            status = null;
        }
        if (status != null) {
            if (overwrite && !status.isDirectory()) {
                delete(client, file, false);
            } else {
                throw new FileAlreadyExistsException("File already exists: " + file);
            }
        }

        Path parent = absolute.getParent();
        if (parent == null || !mkdirs(client, parent, FsPermission.getDirDefault())) {
            parent = (parent == null) ? new Path("/") : parent;
            throw new IOException("create(): Mkdirs failed to create: " + parent);
        }
        client.allocate(bufferSize);
        // Change to parent directory on the server. Only then can we write to the
        // file on the server by opening up an OutputStream. As a side effect the
        // working directory on the server is changed to the parent directory of the
        // file. The FTP client connection is closed when close() is called on the
        // FSDataOutputStream.
        enterTransferDirectory(client, parent);
        FSDataOutputStream fos =
                new FSDataOutputStream(client.storeFileStream(file.getName()), statistics) {
                    @Override
                    public void close() throws IOException {
                        try {
                            super.close();
                            if (!client.isConnected()) {
                                throw new FTPException("Client not connected");
                            }
                            if (!client.completePendingCommand()) {
                                throw new FTPException(
                                        "Could not complete transfer, Reply Code - "
                                                + client.getReplyCode());
                            }
                        } finally {
                            disconnect(client);
                        }
                    }
                };
        if (!FTPReply.isPositivePreliminary(client.getReplyCode())) {
            // The ftpClient is an inconsistent state. Must close the stream
            // which in turn will logout and disconnect from FTP server
            fos.close();
            throw new IOException("Unable to create file: " + file + ", Aborting");
        }
        return fos;
    }

    /**
     * Appends bytes to an existing file through the FTP APPE command.
     *
     * <p>A stream obtained via this call must be closed before using other APIs of this class or
     * else the invocation will block.
     */
    @Override
    public FSDataOutputStream append(Path file, int bufferSize, Progressable progress)
            throws IOException {
        final FTPClient client = connect();
        try {
            return appendTransfer(client, file, bufferSize);
        } catch (IOException | RuntimeException failure) {
            disconnect(client);
            throw failure;
        }
    }

    private FSDataOutputStream appendTransfer(FTPClient client, Path file, int bufferSize)
            throws IOException {
        Path workDir = new Path(client.printWorkingDirectory());
        Path absolute = makeAbsolute(workDir, file);
        FileStatus status = getFileStatus(client, absolute);
        if (status.isDirectory()) {
            throw new FileNotFoundException("Path " + file + " is a directory.");
        }

        Path parent = absolute.getParent();
        client.allocate(bufferSize);
        enterTransferDirectory(client, parent);
        FSDataOutputStream fos =
                new FSDataOutputStream(client.appendFileStream(file.getName()), statistics) {
                    @Override
                    public void close() throws IOException {
                        IOException closeException = null;
                        try {
                            super.close();
                            if (!client.isConnected()) {
                                throw new FTPException("Client not connected");
                            }
                            boolean cmdCompleted = client.completePendingCommand();
                            if (!cmdCompleted) {
                                throw new FTPException(
                                        "Could not complete transfer, Reply Code - "
                                                + client.getReplyCode());
                            }
                        } catch (IOException | FTPException e) {
                            closeException =
                                    e instanceof IOException
                                            ? (IOException) e
                                            : new IOException(e.getMessage(), e);
                        } finally {
                            // disconnect() is deliberately lenient: it returns when the client is
                            // already disconnected and only logs logout failures, so releasing the
                            // connection here can never mask closeException.
                            disconnect(client);
                        }
                        if (closeException != null) {
                            throw closeException;
                        }
                    }
                };
        if (!FTPReply.isPositivePreliminary(client.getReplyCode())) {
            try {
                fos.close();
            } catch (IOException | FTPException e) {
                LOG.warn("Close rejected FTP append stream failed, ignore cleanup error.", e);
            }
            throw new IOException("Unable to append file: " + file + ", Aborting");
        }
        return fos;
    }

    /**
     * Convenience method, so that we don't open a new connection when using this method from within
     * another method. Otherwise every API invocation incurs the overhead of opening/closing a TCP
     * connection.
     *
     * @throws IOException on IO problems other than FileNotFoundException
     */
    private boolean exists(FTPClient client, Path file) throws IOException {
        try {
            return getFileStatus(client, file) != null;
        } catch (FileNotFoundException fnfe) {
            LOG.debug("File does not exist: " + file, fnfe);
            return false;
        }
    }

    @Override
    public boolean delete(Path file, boolean recursive) throws IOException {
        FTPClient client = connect();
        try {
            boolean success = delete(client, file, recursive);
            return success;
        } finally {
            disconnect(client);
        }
    }

    /**
     * Convenience method, so that we don't open a new connection when using this method from within
     * another method. Otherwise every API invocation incurs the overhead of opening/closing a TCP
     * connection.
     */
    private boolean delete(FTPClient client, Path file, boolean recursive) throws IOException {
        Path workDir = new Path(client.printWorkingDirectory());
        Path absolute = makeAbsolute(workDir, file);
        String pathName = absolute.toUri().getPath();
        try {
            FileStatus fileStat = getFileStatus(client, absolute);
            if (fileStat.isFile()) {
                return client.deleteFile(pathName);
            }
        } catch (FileNotFoundException e) {
            // the file is not there
            return false;
        }
        FileStatus[] dirEntries = listStatus(client, absolute);
        if (dirEntries != null && dirEntries.length > 0 && !recursive) {
            throw new IOException("Directory: " + file + " is not empty.");
        }
        if (dirEntries != null) {
            for (int i = 0; i < dirEntries.length; i++) {
                delete(client, new Path(absolute, dirEntries[i].getPath()), recursive);
            }
        }
        return client.removeDirectory(pathName);
    }

    private FsAction getFsAction(int accessGroup, FTPFile ftpFile) {
        FsAction action = FsAction.NONE;
        if (ftpFile.hasPermission(accessGroup, FTPFile.READ_PERMISSION)) {
            action.or(FsAction.READ);
        }
        if (ftpFile.hasPermission(accessGroup, FTPFile.WRITE_PERMISSION)) {
            action.or(FsAction.WRITE);
        }
        if (ftpFile.hasPermission(accessGroup, FTPFile.EXECUTE_PERMISSION)) {
            action.or(FsAction.EXECUTE);
        }
        return action;
    }

    private FsPermission getPermissions(FTPFile ftpFile) {
        FsAction user;
        FsAction group;
        FsAction others;
        user = getFsAction(FTPFile.USER_ACCESS, ftpFile);
        group = getFsAction(FTPFile.GROUP_ACCESS, ftpFile);
        others = getFsAction(FTPFile.WORLD_ACCESS, ftpFile);
        return new FsPermission(user, group, others);
    }

    @Override
    public URI getUri() {
        return uri;
    }

    @Override
    public FileStatus[] listStatus(Path file) throws IOException {
        FTPClient client = connect();
        try {
            FileStatus[] stats = listStatus(client, file);
            return stats;
        } finally {
            disconnect(client);
        }
    }

    @Override
    public FileStatusListingSession openFileStatusListingSession() throws IOException {
        return new FtpListingSession(connect());
    }

    private final class FtpListingSession implements FileStatusListingSession {
        private static final int PAGE_SIZE = 1_000;
        private final FTPClient client;

        private FtpListingSession(FTPClient client) {
            this.client = client;
        }

        @Override
        public FileStatus getFileStatus(Path path) throws IOException {
            return SeaTunnelFTPFileSystem.this.getFileStatus(client, path);
        }

        @Override
        public void list(Path directory, FileStatusConsumer consumer) throws IOException {
            Path workDir = new Path(client.printWorkingDirectory());
            Path absolute = makeAbsolute(workDir, directory);
            String previousDirectory = client.printWorkingDirectory();
            if (!client.changeWorkingDirectory(absolute.toUri().getPath())) {
                throw new FileNotFoundException("FTP directory does not exist: " + mask(absolute));
            }
            Throwable failure = null;
            try {
                FTPListParseEngine engine = client.initiateListParsing();
                if (!FTPReply.isPositiveCompletion(client.getReplyCode())) {
                    throw new IOException(
                            "FTP LIST failed for path="
                                    + mask(absolute)
                                    + ", replyCode="
                                    + client.getReplyCode());
                }
                while (engine.hasNext()) {
                    FTPFile[] files = engine.getNext(PAGE_SIZE);
                    int skipped = emitFileStatuses(files, absolute, consumer);
                    if (skipped > 0) {
                        LOG.warn(
                                "Skipped "
                                        + skipped
                                        + " unparseable FTP listing entries under "
                                        + mask(absolute));
                    }
                }
            } catch (IOException | RuntimeException | Error e) {
                failure = e;
                throw e;
            } finally {
                if (!client.changeWorkingDirectory(previousDirectory)) {
                    IOException restoreFailure =
                            new IOException(
                                    "Failed to restore FTP working directory, replyCode="
                                            + client.getReplyCode());
                    if (failure != null) {
                        failure.addSuppressed(restoreFailure);
                    } else {
                        throw restoreFailure;
                    }
                }
            }
        }

        @Override
        public void close() throws IOException {
            disconnect(client);
        }
    }

    int emitFileStatuses(
            FTPFile[] files, Path parent, FileStatusListingSession.FileStatusConsumer consumer)
            throws IOException {
        int skipped = 0;
        for (FTPFile file : files) {
            if (file == null) {
                skipped++;
                continue;
            }
            String name = file.getName();
            if (!".".equals(name) && !"..".equals(name)) {
                consumer.accept(getFileStatus(file, parent));
            }
        }
        return skipped;
    }

    private static String mask(Path path) {
        URI uri = path.toUri();
        if (uri.getUserInfo() == null || uri.getAuthority() == null) {
            return path.toString();
        }
        return path.toString().replace(uri.getUserInfo() + "@", "***@");
    }

    /**
     * A failed LIST can produce an empty array. Only translate a 550 to missing when a successful
     * ancestor listing proves absence. Walk the already resolved path up to the working directory
     * without resolving it a second time against a non-root login path.
     */
    private FTPFile[] listDirectory(FTPClient client, Path directory, Path workDir)
            throws IOException {
        FTPFile[] files = client.listFiles(directory.toUri().getPath());
        int reply = client.getReplyCode();
        if (ftpsMode == FtpsMode.NONE || FTPReply.isPositiveCompletion(reply)) {
            return files;
        }
        if (reply == 550 && workDir != null) {
            Path child = new Path(directory.toUri().getPath());
            while (!child.equals(workDir) && child.getParent() != null) {
                Path parent = child.getParent();
                FTPFile[] siblings = client.listFiles(parent.toUri().getPath());
                int parentReply = client.getReplyCode();
                if (FTPReply.isPositiveCompletion(parentReply)) {
                    for (FTPFile sibling : siblings) {
                        if (child.getName().equals(sibling.getName())) {
                            throw new IOException(
                                    "FTPS LIST failed for "
                                            + mask(directory)
                                            + ", reply code "
                                            + reply);
                        }
                    }
                    throw new FileNotFoundException("Missing FTPS directory " + mask(child));
                }
                if (parentReply != 550) {
                    break;
                }
                child = parent;
            }
        }
        throw new IOException("FTPS LIST failed for " + mask(directory) + ", reply code " + reply);
    }

    private FileStatus[] listStatus(FTPClient client, Path file) throws IOException {
        Path workDir = new Path(client.printWorkingDirectory());
        Path absolute = makeAbsolute(workDir, file);
        FileStatus fileStat = getFileStatus(client, absolute);
        if (fileStat.isFile()) {
            return new FileStatus[] {fileStat};
        }
        FTPFile[] ftpFiles = listDirectory(client, absolute, null);
        FileStatus[] fileStats = new FileStatus[ftpFiles.length];
        for (int i = 0; i < ftpFiles.length; i++) {
            fileStats[i] = getFileStatus(ftpFiles[i], absolute);
        }
        return fileStats;
    }

    @Override
    public FileStatus getFileStatus(Path file) throws IOException {
        FTPClient client = connect();
        try {
            FileStatus status = getFileStatus(client, file);
            return status;
        } finally {
            disconnect(client);
        }
    }

    /**
     * Convenience method, so that we don't open a new connection when using this method from within
     * another method. Otherwise every API invocation incurs the overhead of opening/closing a TCP
     * connection.
     */
    private FileStatus getFileStatus(FTPClient client, Path file) throws IOException {
        FileStatus fileStat = null;
        Path workDir = new Path(client.printWorkingDirectory());
        Path absolute = makeAbsolute(workDir, file);
        Path parentPath = absolute.getParent();
        // A non-root FTP login directory is also a known directory. Its parent may be inaccessible.
        if (parentPath == null || (ftpsMode != FtpsMode.NONE && absolute.equals(workDir))) {
            long length = -1; // Length of root dir on server not known
            boolean isDir = true;
            int blockReplication = 1;
            long blockSize = DEFAULT_BLOCK_SIZE; // Block Size not known.
            long modTime = -1; // Modification time of root dir not known.
            Path root = parentPath == null ? new Path("/") : workDir;
            return new FileStatus(
                    length, isDir, blockReplication, blockSize, modTime, root.makeQualified(this));
        }
        FTPFile[] ftpFiles = listDirectory(client, parentPath, workDir);
        if (ftpFiles != null) {
            for (FTPFile ftpFile : ftpFiles) {
                if (ftpFile.getName().equals(file.getName())) { // file found in dir
                    fileStat = getFileStatus(ftpFile, parentPath);
                    break;
                }
            }
            if (fileStat == null) {
                throw new FileNotFoundException("File " + file + " does not exist.");
            }
        } else {
            throw new FileNotFoundException("File " + file + " does not exist.");
        }
        return fileStat;
    }

    /**
     * Convert the file information in FTPFile to a {@link FileStatus} object. *
     *
     * @param ftpFile ftpFile
     * @param parentPath parent path
     * @return FileStatus
     */
    private FileStatus getFileStatus(FTPFile ftpFile, Path parentPath) {
        long length = ftpFile.getSize();
        boolean isDir = ftpFile.isDirectory();
        int blockReplication = 1;
        // Using default block size since there is no way in FTP client to know of
        // block sizes on server. The assumption could be less than ideal.
        long blockSize = DEFAULT_BLOCK_SIZE;
        long modTime = ftpFile.getTimestamp().getTimeInMillis();
        long accessTime = 0;
        FsPermission permission = getPermissions(ftpFile);
        String user = ftpFile.getUser();
        String group = ftpFile.getGroup();
        Path filePath = new Path(parentPath, ftpFile.getName());
        return new FileStatus(
                length,
                isDir,
                blockReplication,
                blockSize,
                modTime,
                accessTime,
                permission,
                user,
                group,
                filePath.makeQualified(this));
    }

    @Override
    public boolean mkdirs(Path file, FsPermission permission) throws IOException {
        FTPClient client = connect();
        try {
            boolean success = mkdirs(client, file, permission);
            return success;
        } finally {
            disconnect(client);
        }
    }

    /**
     * Convenience method, so that we don't open a new connection when using this method from within
     * another method. Otherwise every API invocation incurs the overhead of opening/closing a TCP
     * connection.
     */
    private boolean mkdirs(FTPClient client, Path file, FsPermission permission)
            throws IOException {
        Path workDir = new Path(client.printWorkingDirectory());
        Path absolute = makeAbsolute(workDir, file);
        // If directory already exists, return true
        if (exists(client, absolute)) {
            if (isFile(client, absolute)) {
                throw new ParentNotDirectoryException(
                        String.format(
                                "Can't make directory for path %s since it is a file.", absolute));
            }
            return true;
        }

        // Create parent directories if they don't exist
        Path parent = absolute.getParent();
        if (parent != null && !exists(client, parent)) {
            mkdirs(client, parent, FsPermission.getDirDefault());
        }

        // Create the directory
        String pathName = absolute.getName();
        String parentDir = parent != null ? parent.toUri().getPath() : "/";

        // Change to parent directory
        if (!client.changeWorkingDirectory(parentDir)) {
            throw new IOException(
                    String.format(
                            "Failed to change working directory to %s, FTP reply code: %d, reply string: %s",
                            parentDir, client.getReplyCode(), client.getReplyString()));
        }
        // Create directory
        boolean created = client.makeDirectory(pathName);
        if (!created) {
            // Double check if directory was actually created (some FTP servers don't return true)
            if (!exists(client, absolute)) {
                throw new IOException(
                        String.format(
                                "Failed to create directory %s in %s, FTP reply code: %d, reply string: %s",
                                pathName,
                                parentDir,
                                client.getReplyCode(),
                                client.getReplyString()));
            }
        }
        return true;
    }

    /**
     * Convenience method, so that we don't open a new connection when using this method from within
     * another method. Otherwise every API invocation incurs the overhead of opening/closing a TCP
     * connection.
     */
    private boolean isFile(FTPClient client, Path file) {
        try {
            return getFileStatus(client, file).isFile();
        } catch (FileNotFoundException e) {
            return false; // file does not exist
        } catch (IOException ioe) {
            throw new FTPException("File check failed", ioe);
        }
    }

    /*
     * Assuming that parent of both source and destination is the same. Is the
     * assumption correct or it is supposed to work like 'move' ?
     */
    @Override
    public boolean rename(Path src, Path dst) throws IOException {
        FTPClient client = connect();
        try {
            boolean success = rename(client, src, dst);
            return success;
        } finally {
            disconnect(client);
        }
    }

    /**
     * Probe for a path being a parent of another
     *
     * @param parent parent path
     * @param child possible child path
     * @return true if the parent's path matches the start of the child's
     */
    private boolean isParentOf(Path parent, Path child) {
        URI parentURI = parent.toUri();
        String parentPath = parentURI.getPath();
        if (!parentPath.endsWith("/")) {
            parentPath += "/";
        }
        URI childURI = child.toUri();
        String childPath = childURI.getPath();
        return childPath.startsWith(parentPath);
    }

    /**
     * Convenience method, so that we don't open a new connection when using this method from within
     * another method. Otherwise every API invocation incurs the overhead of opening/closing a TCP
     * connection.
     *
     * @param client FTPClient
     * @param src src
     * @param dst dst
     * @return result
     * @throws IOException IOException
     */
    private boolean rename(FTPClient client, Path src, Path dst) throws IOException {
        Path workDir = new Path(client.printWorkingDirectory());
        Path absoluteSrc = makeAbsolute(workDir, src);
        Path absoluteDst = makeAbsolute(workDir, dst);
        if (!exists(client, absoluteSrc)) {
            throw new FileNotFoundException("Source path " + src + " does not exist");
        }
        if (isDirectory(absoluteDst)) {
            // destination is a directory: rename goes underneath it with the
            // source name
            absoluteDst = new Path(absoluteDst, absoluteSrc.getName());
        }
        if (exists(client, absoluteDst)) {
            throw new FileAlreadyExistsException("Destination path " + dst + " already exists");
        }
        if (isParentOf(absoluteSrc, absoluteDst)) {
            throw new IOException(
                    "Cannot rename " + absoluteSrc + " under itself" + " : " + absoluteDst);
        }
        String from = absoluteSrc.toUri().getPath();
        String to = absoluteDst.toUri().getPath();
        return client.rename(from, to);
    }

    @Override
    public Path getWorkingDirectory() {
        // Return home directory always since we do not maintain state.
        return getHomeDirectory();
    }

    @Override
    public Path getHomeDirectory() {
        FTPClient client = null;
        try {
            client = connect();
            Path homeDir = new Path(client.printWorkingDirectory());
            return homeDir;
        } catch (IOException ioe) {
            throw new FTPException("Failed to get home directory", ioe);
        } finally {
            disconnect(client);
        }
    }

    @Override
    public void setWorkingDirectory(Path newDir) {
        // we do not maintain the working directory state
    }
}
