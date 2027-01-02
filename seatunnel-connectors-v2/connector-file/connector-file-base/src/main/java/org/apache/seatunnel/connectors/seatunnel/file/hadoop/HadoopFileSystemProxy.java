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

package org.apache.seatunnel.connectors.seatunnel.file.hadoop;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;
import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.Pair;

import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.connectors.seatunnel.file.config.HadoopConf;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileChecksum;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.io.IOUtils;
import org.apache.hadoop.security.UserGroupInformation;

import lombok.NonNull;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;

import java.io.Closeable;
import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.List;

@Slf4j
public class HadoopFileSystemProxy implements Serializable, Closeable {

    private static final int DEFAULT_BUFFER_SIZE = 4096;
    private static final String APPEND_TARGET_LENGTH_MARKER_SUFFIX = ".append-target-length";
    private static final String KRB5_CONF_PROPERTY = "java.security.krb5.conf";

    private transient UserGroupInformation userGroupInformation;
    private transient FileSystem fileSystem;

    private transient Configuration configuration;
    private final HadoopConf hadoopConf;
    private boolean isAuthTypeKerberos;

    public HadoopFileSystemProxy(@NonNull HadoopConf hadoopConf) {
        this.hadoopConf = hadoopConf;
        // eager initialization
        initialize();
    }

    public boolean fileExist(@NonNull String filePath) throws IOException {
        return execute(() -> getFileSystem().exists(new Path(filePath)));
    }

    /**
     * Qualifies a path against this proxy's configured filesystem.
     *
     * <p>This preserves the filesystem scheme and authority for paths configured without a URI,
     * such as a relative FTP backup path.
     *
     * @param filePath path to qualify
     * @return path qualified with the configured filesystem URI
     */
    public String makeQualifiedPath(@NonNull String filePath) {
        return getFileSystem().makeQualified(new Path(filePath)).toString();
    }

    public boolean isFile(@NonNull String filePath) throws IOException {
        return execute(() -> getFileSystem().getFileStatus(new Path(filePath)).isFile());
    }

    public void createFile(@NonNull String filePath) throws IOException {
        execute(
                () -> {
                    if (!getFileSystem().createNewFile(new Path(filePath))) {
                        throw CommonError.fileOperationFailed("SeaTunnel", "create", filePath);
                    }
                    return Void.class;
                });
    }

    public void deleteFile(@NonNull String filePath) throws IOException {
        execute(
                () -> {
                    Path path = new Path(filePath);
                    if (getFileSystem().exists(path)) {
                        if (!getFileSystem().delete(path, true)) {
                            throw CommonError.fileOperationFailed("SeaTunnel", "delete", filePath);
                        }
                    }
                    return Void.class;
                });
    }

    public boolean deleteEmptyDirectory(@NonNull String filePath) throws IOException {
        return execute(
                () -> {
                    Path path = new Path(filePath);
                    FileSystem fileSystem = getFileSystem();
                    try {
                        if (!fileSystem.exists(path)
                                || !fileSystem.getFileStatus(path).isDirectory()) {
                            return false;
                        }
                        FileStatus[] children = fileSystem.listStatus(path);
                        if (children != null && children.length > 0) {
                            return false;
                        }
                        return fileSystem.delete(path, false);
                    } catch (IOException e) {
                        log.debug(
                                "Skip deleting empty directory {}, it may be changed concurrently",
                                filePath,
                                e);
                        return false;
                    }
                });
    }

    public void renameFile(
            @NonNull String oldFilePath,
            @NonNull String newFilePath,
            boolean removeWhenNewFilePathExist)
            throws IOException {
        execute(
                () -> {
                    Path oldPath = new Path(oldFilePath);
                    Path newPath = new Path(newFilePath);

                    if (!fileExist(oldPath.toString())) {
                        if (fileExist(newPath.toString())) {
                            log.info(
                                    "Rename file from [{}] to [{}] already finished in a previous "
                                            + "commit, skip.",
                                    oldPath,
                                    newPath);
                            return Void.class;
                        }
                        throw new IOException(
                                "Cannot rename file from ["
                                        + oldPath
                                        + "] to ["
                                        + newPath
                                        + "]: both source and target are missing.");
                    }

                    if (removeWhenNewFilePathExist) {
                        if (fileExist(newFilePath)) {
                            getFileSystem().delete(newPath, true);
                            log.info("Delete already file: {}", newPath);
                        }
                    }
                    if (!fileExist(newPath.getParent().toString())) {
                        createDir(newPath.getParent().toString());
                    }

                    if (getFileSystem().rename(oldPath, newPath)) {
                        log.info("rename file :[" + oldPath + "] to [" + newPath + "] finish");
                    } else {
                        throw CommonError.fileOperationFailed(
                                "SeaTunnel", "rename", oldFilePath + " -> " + newFilePath);
                    }
                    return Void.class;
                });
    }

    /**
     * Appends a temporary file to an existing target file, or moves it when the target is absent.
     *
     * <p>The move path preserves the normal rename behavior for the first committed file. Later
     * commits record the target length before appending. If a retry sees the expected post-append
     * length, it only cleans the temporary file instead of appending the same bytes again.
     *
     * <p>A retry is therefore idempotent only when it replays the same aggregated commit info (for
     * example a commit re-run after restore). Once abort() has deleted the transaction directory
     * together with its markers, a later commit re-appends bytes that may already have been
     * written: FTP append mode is at-least-once in that case, not exactly-once.
     */
    public void appendFile(@NonNull String sourceFilePath, @NonNull String targetFilePath)
            throws IOException {
        execute(
                () -> {
                    Path sourcePath = new Path(sourceFilePath);
                    Path targetPath = new Path(targetFilePath);
                    Path markerPath = new Path(sourceFilePath + APPEND_TARGET_LENGTH_MARKER_SUFFIX);
                    FileSystem fileSystem = getFileSystem();
                    if (!fileSystem.exists(sourcePath)) {
                        deleteAppendMarkerIfExists(fileSystem, markerPath);
                        log.warn(
                                "append file:[{}] to [{}] already finished in the last commit, skip.",
                                sourcePath,
                                targetPath);
                        return Void.class;
                    }
                    if (!fileSystem.exists(targetPath)) {
                        renameFile(sourceFilePath, targetFilePath, false);
                        return Void.class;
                    }
                    long sourceLength = fileSystem.getFileStatus(sourcePath).getLen();
                    long initialTargetLength =
                            getOrCreateAppendTargetLength(fileSystem, markerPath, targetPath);
                    long expectedTargetLength = initialTargetLength + sourceLength;
                    long currentTargetLength = fileSystem.getFileStatus(targetPath).getLen();
                    if (currentTargetLength == expectedTargetLength) {
                        cleanupCommittedAppend(fileSystem, sourcePath, markerPath);
                        log.info(
                                "append file:[{}] to [{}] already applied in the last commit, cleanup source file.",
                                sourcePath,
                                targetPath);
                        return Void.class;
                    }
                    if (currentTargetLength != initialTargetLength) {
                        throw new IOException(
                                String.format(
                                        "Cannot append file [%s] to [%s], target length changed from [%s] to [%s] before append.",
                                        sourcePath,
                                        targetPath,
                                        initialTargetLength,
                                        currentTargetLength));
                    }
                    try (FSDataInputStream inputStream = fileSystem.open(sourcePath);
                            FSDataOutputStream outputStream =
                                    fileSystem.append(targetPath, DEFAULT_BUFFER_SIZE, null)) {
                        IOUtils.copyBytes(inputStream, outputStream, DEFAULT_BUFFER_SIZE, false);
                    }
                    long actualTargetLength = fileSystem.getFileStatus(targetPath).getLen();
                    if (actualTargetLength != expectedTargetLength) {
                        throw new IOException(
                                String.format(
                                        "Append file [%s] to [%s] finished with unexpected target length [%s], expected [%s].",
                                        sourcePath,
                                        targetPath,
                                        actualTargetLength,
                                        expectedTargetLength));
                    }
                    cleanupCommittedAppend(fileSystem, sourcePath, markerPath);
                    log.info("append file:[{}] to [{}] finish", sourcePath, targetPath);
                    return Void.class;
                });
    }

    private long getOrCreateAppendTargetLength(
            FileSystem fileSystem, Path markerPath, Path targetPath) throws IOException {
        if (fileSystem.exists(markerPath)) {
            try (FSDataInputStream inputStream = fileSystem.open(markerPath)) {
                byte[] bytes = new byte[64];
                int length = inputStream.read(bytes);
                if (length <= 0) {
                    throw new IOException("Append target length marker is empty: " + markerPath);
                }
                return Long.parseLong(new String(bytes, 0, length, StandardCharsets.UTF_8).trim());
            }
        }
        long targetLength = fileSystem.getFileStatus(targetPath).getLen();
        try (FSDataOutputStream outputStream = fileSystem.create(markerPath, false)) {
            outputStream.write(Long.toString(targetLength).getBytes(StandardCharsets.UTF_8));
        }
        return targetLength;
    }

    private void cleanupCommittedAppend(FileSystem fileSystem, Path sourcePath, Path markerPath)
            throws IOException {
        if (!fileSystem.delete(sourcePath, false)) {
            throw CommonError.fileOperationFailed("SeaTunnel", "delete", sourcePath.toString());
        }
        deleteAppendMarkerIfExists(fileSystem, markerPath);
    }

    private void deleteAppendMarkerIfExists(FileSystem fileSystem, Path markerPath)
            throws IOException {
        if (fileSystem.exists(markerPath) && !fileSystem.delete(markerPath, false)) {
            log.warn("Delete append marker [{}] failed, ignore this cleanup error.", markerPath);
        }
    }

    public void createDir(@NonNull String filePath) throws IOException {
        execute(
                () -> {
                    Path dfs = new Path(filePath);
                    FileSystem fs = getFileSystem();

                    if (fs.mkdirs(dfs)) {
                        return Void.class;
                    }

                    if (fs.exists(dfs)) {
                        return Void.class;
                    }

                    IOException enhanced = enhanceMkdirsException(fs, dfs, "create directory");
                    throw CommonError.fileOperationFailed(
                            "SeaTunnel", "create", filePath, enhanced);
                });
    }

    public List<LocatedFileStatus> listFile(String path) throws IOException {
        return execute(
                () -> {
                    List<LocatedFileStatus> fileList = new ArrayList<>();
                    if (!fileExist(path)) {
                        return fileList;
                    }
                    Path fileName = new Path(path);
                    RemoteIterator<LocatedFileStatus> locatedFileStatusRemoteIterator =
                            getFileSystem().listFiles(fileName, false);
                    while (locatedFileStatusRemoteIterator.hasNext()) {
                        fileList.add(locatedFileStatusRemoteIterator.next());
                    }
                    return fileList;
                });
    }

    /** Checks for a file without collecting the directory listing in memory. */
    public boolean hasAnyFile(@NonNull String path, boolean recursive) throws IOException {
        return execute(
                () -> {
                    Path fileName = new Path(path);
                    FileSystem fileSystem = getFileSystem();
                    return fileSystem.exists(fileName)
                            && fileSystem.listFiles(fileName, recursive).hasNext();
                });
    }

    public List<Path> getAllSubFiles(@NonNull String filePath) throws IOException {
        return execute(
                () -> {
                    List<Path> pathList = new ArrayList<>();
                    if (!fileExist(filePath)) {
                        return pathList;
                    }
                    Path fileName = new Path(filePath);
                    FileStatus[] status = getFileSystem().listStatus(fileName);
                    if (status != null) {
                        for (FileStatus fileStatus : status) {
                            if (fileStatus.isDirectory()) {
                                pathList.add(fileStatus.getPath());
                            }
                        }
                    }
                    return pathList;
                });
    }

    public FileStatus[] listStatus(String filePath) throws IOException {
        return execute(() -> getFileSystem().listStatus(new Path(filePath)));
    }

    /** Opens one reusable directory-listing session for a complete discovery pass. */
    public FileStatusListingSession openFileStatusListingSession() throws IOException {
        FileSystem fs = getFileSystem();
        if (fs instanceof StreamingFileSystem) {
            return ((StreamingFileSystem) fs).openFileStatusListingSession();
        }
        return new HadoopListingSession();
    }

    public FileStatus getFileStatus(String filePath) throws IOException {
        return execute(() -> getFileSystem().getFileStatus(new Path(filePath)));
    }

    private final class HadoopListingSession implements FileStatusListingSession {
        @Override
        public FileStatus getFileStatus(Path path) throws IOException {
            return execute(() -> getFileSystem().getFileStatus(path));
        }

        @Override
        public void list(Path directory, FileStatusConsumer consumer) throws IOException {
            execute(
                    () -> {
                        FileSystem fs = getFileSystem();
                        int emitted = 0;
                        try {
                            RemoteIterator<? extends FileStatus> iterator;
                            if ("s3a".equalsIgnoreCase(fs.getScheme())) {
                                iterator = fs.listLocatedStatus(directory);
                            } else {
                                iterator = fs.listStatusIterator(directory);
                            }
                            while (iterator.hasNext()) {
                                consumer.accept(iterator.next());
                                emitted++;
                            }
                        } catch (UnsupportedOperationException e) {
                            if (emitted > 0) {
                                throw e;
                            }
                            for (FileStatus status : fs.listStatus(directory)) {
                                consumer.accept(status);
                            }
                        }
                        return Void.class;
                    });
        }

        @Override
        public void close() {
            // The proxy owns the Hadoop FileSystem lifecycle.
        }
    }

    public FileChecksum getFileChecksum(String filePath) throws IOException {
        return execute(() -> getFileSystem().getFileChecksum(new Path(filePath)));
    }

    public FSDataOutputStream getOutputStream(String filePath) throws IOException {
        return execute(
                () -> {
                    Path path = new Path(filePath);
                    FileSystem fs = getFileSystem();
                    try {
                        return fs.create(path, true);
                    } catch (IOException e) {
                        IOException enhanced =
                                enhanceMkdirsException(
                                        fs, path.getParent(), "create file " + path.getName(), e);
                        throw CommonError.fileOperationFailed(
                                "SeaTunnel", "create", filePath, enhanced);
                    }
                });
    }

    public FSDataInputStream getInputStream(String filePath) throws IOException {
        return execute(() -> getFileSystem().open(new Path(filePath)));
    }

    public FileSystem getFileSystem() {
        if (fileSystem == null) {
            initialize();
        }
        return fileSystem;
    }

    /** The {@link Configuration} this proxy was built with, initializing it if necessary. */
    public Configuration getConfiguration() {
        if (configuration == null) {
            initialize();
        }
        return configuration;
    }

    /** Returns the scheme of the initialized target or source file system. */
    public String getScheme() {
        return getFileSystem().getScheme();
    }

    @SneakyThrows
    public <T> T doWithHadoopAuth(HadoopLoginFactory.LoginFunction<T> loginFunction) {
        if (configuration == null) {
            this.configuration = createConfiguration();
        }
        if (enableKerberos()) {
            configuration.set("hadoop.security.authentication", "kerberos");
            return HadoopLoginFactory.loginWithKerberos(
                    configuration,
                    hadoopConf.getKrb5Path(),
                    hadoopConf.getKerberosPrincipal(),
                    hadoopConf.getKerberosKeytabPath(),
                    loginFunction);
        }
        if (enableRemoteUser()) {
            return HadoopLoginFactory.loginWithRemoteUser(
                    configuration, hadoopConf.getRemoteUser(), loginFunction);
        }
        return loginFunction.run(configuration, UserGroupInformation.getCurrentUser());
    }

    @Override
    public void close() throws IOException {
        try {
            if (userGroupInformation != null && isAuthTypeKerberos) {
                userGroupInformation.logoutUserFromKeytab();
            }
        } finally {
            if (fileSystem != null) {
                try {
                    fileSystem.close();
                } finally {
                    // Drop the reference so a later getFileSystem() re-initializes instead of
                    // handing back a closed FileSystem.
                    fileSystem = null;
                }
            }
        }
    }

    @SneakyThrows
    private void initialize() {
        this.configuration = createConfiguration();
        if (enableKerberos()) {
            configuration.set("hadoop.security.authentication", "kerberos");
            initializeWithKerberosLogin();
            isAuthTypeKerberos = true;
            return;
        }
        if (enableRemoteUser()) {
            initializeWithRemoteUserLogin();
            isAuthTypeKerberos = true;
            return;
        }
        fileSystem = getFileSystemWithDiagnostics(configuration);
        fileSystem.setWriteChecksum(false);
        isAuthTypeKerberos = false;
    }

    private Configuration createConfiguration() {
        Configuration configuration = hadoopConf.toConfiguration();
        hadoopConf.setExtraOptionsForConfiguration(configuration);
        return configuration;
    }

    private IOException enhanceMkdirsException(FileSystem fs, Path path, String operation)
            throws IOException {
        return enhanceMkdirsException(fs, path, operation, null);
    }

    private IOException enhanceMkdirsException(
            FileSystem fs, Path path, String operation, IOException cause) throws IOException {
        StringBuilder reason = new StringBuilder();

        if (!fs.exists(path)) {
            Path parent = path.getParent();
            if (parent != null && !fs.exists(parent)) {
                reason.append("Parent directory does not exist: ").append(parent).append(". ");
            } else {
                reason.append("Directory does not exist and creation failed: ")
                        .append(path)
                        .append(". ");
            }

            try {
                fs.getFileStatus(path);
            } catch (IOException e) {
                if (e.getMessage() != null) {
                    if (e.getMessage().contains("Permission denied")) {
                        reason.append("Permission denied. ");
                    } else {
                        reason.append("Hadoop error: ").append(e.getMessage()).append(". ");
                    }
                }
            }
        } else {
            reason.append("Path exists but may be inaccessible: ").append(path).append(". ");
        }

        reason.append("Operation: ")
                .append(operation)
                .append(". ")
                .append("Current working directory: ")
                .append(fs.getWorkingDirectory());

        IOException enhanced = new IOException(reason.toString());
        if (cause != null) {
            enhanced.addSuppressed(cause);
        }
        return enhanced;
    }

    private boolean enableKerberos() {
        boolean kerberosPrincipalEmpty = StringUtils.isBlank(hadoopConf.getKerberosPrincipal());
        boolean kerberosKeytabPathEmpty = StringUtils.isBlank(hadoopConf.getKerberosKeytabPath());
        if (kerberosKeytabPathEmpty && kerberosPrincipalEmpty) {
            return false;
        }
        if (!kerberosPrincipalEmpty && !kerberosKeytabPathEmpty) {
            return true;
        }
        if (kerberosPrincipalEmpty) {
            throw new IllegalArgumentException("Please set kerberosPrincipal");
        }
        throw new IllegalArgumentException("Please set kerberosKeytabPath");
    }

    private void initializeWithKerberosLogin() throws IOException, InterruptedException {
        Pair<UserGroupInformation, FileSystem> pair =
                HadoopLoginFactory.loginWithKerberos(
                        configuration,
                        hadoopConf.getKrb5Path(),
                        hadoopConf.getKerberosPrincipal(),
                        hadoopConf.getKerberosKeytabPath(),
                        (configuration, userGroupInformation) -> {
                            this.userGroupInformation = userGroupInformation;
                            this.fileSystem = getFileSystemWithDiagnostics(configuration);
                            return Pair.of(userGroupInformation, fileSystem);
                        });
        userGroupInformation = pair.getKey();
        fileSystem = pair.getValue();
        fileSystem.setWriteChecksum(false);
        log.info("Create FileSystem success with Kerberos: {}.", hadoopConf.getKerberosPrincipal());
    }

    /**
     * Creates the Hadoop {@link FileSystem} for the given configuration, rewriting a classpath
     * mismatch into a diagnosable failure.
     *
     * <p>{@code FileSystem.get()} constructs a {@code DFSClient}, which reaches into Hadoop
     * internals (e.g. {@code FsTracer}) whose method signatures have changed across Hadoop
     * releases. If the Hadoop client jars actually resolved at runtime (this dependency is {@code
     * provided}, so it comes from the deployment environment, not this project's shaded jar) don't
     * match what SeaTunnel was built against, that surfaces as a raw {@link LinkageError} deep in
     * Hadoop's own code with no indication of the real cause.
     *
     * <p>Nothing about that failure is specific to one authentication mode, so all three {@code
     * FileSystem.get()} call sites in this class -- the plain path, the Kerberos path and the
     * remote-user path -- are routed through here.
     *
     * @param configuration Hadoop configuration to build the filesystem from
     * @return the filesystem for {@code configuration}
     * @throws IOException if the filesystem cannot be created, including the diagnostic rewrite of
     *     a {@code LinkageError} raised while loading or linking Hadoop classes
     */
    private static FileSystem getFileSystemWithDiagnostics(Configuration configuration)
            throws IOException {
        return wrapClasspathMismatch(() -> FileSystem.get(configuration));
    }

    @FunctionalInterface
    interface FileSystemSupplier {
        FileSystem get() throws IOException;
    }

    /**
     * Invokes {@code supplier} and rewrites a {@link LinkageError} raised while loading or linking
     * Hadoop classes into an {@link IOException} that reports the concrete failure and the likely
     * causes, keeping the original error as the cause.
     *
     * <p>The whole {@code LinkageError} family is caught, because every member of it leaves the
     * caller with the same unusable filesystem and an otherwise unexplained stack trace inside
     * Hadoop's own code. Most of them ({@code NoSuchMethodError}, {@code NoClassDefFoundError},
     * {@code NoSuchFieldError}, {@code IncompatibleClassChangeError}) are symptoms of a jar version
     * mismatch, but some ({@code UnsatisfiedLinkError}, {@code ExceptionInInitializerError}, {@code
     * ClassFormatError}, {@code VerifyError}, {@code ClassCircularityError}) are not, so the
     * message names the specific error and presents the version mismatch as a likely rather than a
     * certain cause.
     *
     * <p>Errors outside that family, such as {@code OutOfMemoryError}, still propagate untouched,
     * as does an {@link IOException} raised by the supplier itself.
     *
     * @param supplier filesystem acquisition to guard
     * @return whatever {@code supplier} returns
     * @throws IOException the supplier's own {@code IOException}, or a diagnostic one wrapping a
     *     {@code LinkageError}
     */
    static FileSystem wrapClasspathMismatch(FileSystemSupplier supplier) throws IOException {
        try {
            return supplier.get();
        } catch (LinkageError e) {
            throw new IOException(
                    "Failed to initialize Hadoop FileSystem ("
                            + describeLinkageError(e)
                            + "). This may indicate a Hadoop client version mismatch between "
                            + "SeaTunnel and the Hadoop jars resolved at runtime (the Hadoop "
                            + "dependency here is `provided`, so it comes from your deployment "
                            + "environment, not a bundled version), or another classpath or "
                            + "linkage problem such as a missing native library or an unreadable "
                            + "class file. Compare your runtime Hadoop jars with the build baseline "
                            + "(the reactor POM's seatunnel.shade.hadoop.version property for "
                            + "seatunnel-shade-hadoop3-uber), and see the cause below for the "
                            + "specific failure.",
                    e);
        }
    }

    /**
     * Renders a {@link LinkageError} as a short {@code Type: message} string so the specific
     * failure stays visible in log environments that only capture {@link Throwable#getMessage()}
     * and never print the cause chain.
     *
     * @param e the linkage error to describe
     * @return the error's simple class name, followed by its message when it has one
     */
    private static String describeLinkageError(LinkageError e) {
        String message = e.getMessage();
        return message == null
                ? e.getClass().getSimpleName()
                : e.getClass().getSimpleName() + ": " + message;
    }

    private boolean enableRemoteUser() {
        return StringUtils.isNotBlank(hadoopConf.getRemoteUser());
    }

    private void initializeWithRemoteUserLogin() throws Exception {
        final Pair<UserGroupInformation, FileSystem> pair =
                HadoopLoginFactory.loginWithRemoteUser(
                        configuration,
                        hadoopConf.getRemoteUser(),
                        (configuration, userGroupInformation) -> {
                            this.userGroupInformation = userGroupInformation;
                            this.fileSystem = getFileSystemWithDiagnostics(configuration);
                            return Pair.of(userGroupInformation, fileSystem);
                        });
        log.info("Create FileSystem success with RemoteUser: {}.", hadoopConf.getRemoteUser());
        userGroupInformation = pair.getKey();
        fileSystem = pair.getValue();
        fileSystem.setWriteChecksum(false);
    }

    private <T> T execute(PrivilegedExceptionAction<T> action) throws IOException {
        // The execute method is used to handle privileged actions, ensuring that the correct
        // user context (Kerberos or otherwise) is applied when performing file system operations.
        // This is necessary to maintain security and proper access control in a Hadoop environment.
        // If kerberos is disabled, the action is run directly. If kerberos is enabled, the action
        // is run as a privileged action using the doAsPrivileged method.
        if (isAuthTypeKerberos) {
            return doAsPrivileged(action);
        } else {
            try {
                return action.run();
            } catch (IOException | SeaTunnelRuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    private <T> T doAsPrivileged(PrivilegedExceptionAction<T> action) throws IOException {
        if (fileSystem == null || userGroupInformation == null) {
            initialize();
        }

        try {
            // Ensure Kerberos ticket is valid for long-running jobs
            maybeRelogin();
            return userGroupInformation.doAs(action);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
    }

    /**
     * Refreshes the Kerberos TGT when it is close to expiry.
     *
     * <p>{@link UserGroupInformation#checkTGTAndReloginFromKeytab()} interacts with JVM-global
     * Kerberos state ({@code java.security.krb5.conf} and UGI configuration) in the same way as
     * {@link HadoopLoginFactory#loginWithKerberos}. Running it under the same {@code
     * synchronized(UserGroupInformation.class)} monitor and scoping any {@code krb5Path} override
     * to the relogin call prevents concurrent multi-cluster logins/relogins from corrupting each
     * other's handshake (e.g., {@code KrbException 906}) without leaking a modified process-wide
     * {@code java.security.krb5.conf} to proxies relying on the JVM default.
     */
    private void maybeRelogin() {
        if (!isAuthTypeKerberos || userGroupInformation == null) {
            return;
        }
        try {
            if (userGroupInformation.isFromKeytab()) {
                synchronized (UserGroupInformation.class) {
                    String krb5Path = hadoopConf.getKrb5Path();
                    boolean overrideKrb5 = StringUtils.isNotEmpty(krb5Path);
                    String previousKrb5 =
                            overrideKrb5 ? System.getProperty(KRB5_CONF_PROPERTY) : null;
                    if (overrideKrb5) {
                        System.setProperty(KRB5_CONF_PROPERTY, krb5Path);
                    }
                    try {
                        userGroupInformation.checkTGTAndReloginFromKeytab();
                    } finally {
                        if (overrideKrb5) {
                            if (previousKrb5 == null) {
                                System.clearProperty(KRB5_CONF_PROPERTY);
                            } else {
                                System.setProperty(KRB5_CONF_PROPERTY, previousKrb5);
                            }
                        }
                    }
                }
            }
        } catch (IOException e) {
            log.warn("Kerberos re-login from keytab failed: {}", e.getMessage());
        }
    }
}
