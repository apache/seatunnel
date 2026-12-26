/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.seatunnel.engine.checkpoint.storage.localfile;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;
import org.apache.seatunnel.shade.org.apache.commons.lang3.exception.ExceptionUtils;

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.AbstractCheckpointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;

import org.apache.commons.collections4.MapUtils;
import org.apache.commons.io.FileUtils;

import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.seatunnel.engine.checkpoint.storage.constants.StorageConstants.STORAGE_NAME_SPACE;

/**
 * Checkpoint storage backed by the local filesystem. A checkpoint is written to a uniquely owned
 * temporary file and published with an exclusive hard link, so readers only ever see complete
 * checkpoints and two writers can never replace each other's completed checkpoint. On a namespace
 * that cannot create hard links the publication falls back to an atomic move fenced inside this
 * process, so such a deployment keeps storing checkpoints instead of failing every one of them. The
 * temporary file is created with the process's default file permissions, so the published
 * checkpoint keeps the readability it had before the temporary file was introduced, including for a
 * replacement process that runs as a different identity. One side effect of the temporary file is
 * accepted: if the process dies between creating it and the publication, the orphan {@code .tmp}
 * file stays in the job directory until the whole namespace is deleted on job cancellation or
 * finish, because retention only matches the checkpoint extension.
 */
@Slf4j
public class LocalFileStorage extends AbstractCheckpointStorage {

    private static final String CHECKPOINT_FILE_SUFFIX = "." + FILE_FORMAT;

    private static final String DEFAULT_WINDOWS_OS_NAME_SPACE =
            "C:\\ProgramData\\seatunnel\\checkpoint\\";

    private static final String DEFAULT_LINUX_OS_NAME_SPACE = "/tmp/seatunnel/checkpoint/";

    /** Striped locks fencing the move-based publication fallback inside this process. */
    private static final Object[] PUBLICATION_LOCKS = new Object[64];

    static {
        for (int i = 0; i < PUBLICATION_LOCKS.length; i++) {
            PUBLICATION_LOCKS[i] = new Object();
        }
    }

    /** Whether the move-based publication fallback was already reported for this instance. */
    private final AtomicBoolean hardLinkFallbackLogged = new AtomicBoolean(false);

    public LocalFileStorage(Map<String, String> configuration) {
        initStorage(configuration);
    }

    @Override
    public void initStorage(Map<String, String> configuration) {
        if (MapUtils.isEmpty(configuration)) {
            setDefaultStorageSpaceByOSName();
            return;
        }
        if (StringUtils.isNotBlank(configuration.get(STORAGE_NAME_SPACE))) {
            setStorageNameSpace(configuration.get(STORAGE_NAME_SPACE));
        }
    }

    /** set default storage root directory */
    private void setDefaultStorageSpaceByOSName() {
        if (System.getProperty("os.name").toLowerCase().contains("windows")) {
            setStorageNameSpace(DEFAULT_WINDOWS_OS_NAME_SPACE);
        } else {
            setStorageNameSpace(DEFAULT_LINUX_OS_NAME_SPACE);
        }
    }

    @Override
    public String storeCheckPoint(PipelineState state) throws CheckpointStorageException {
        byte[] datas;
        try {
            datas = serializeCheckPointData(state);
        } catch (IOException e) {
            throw new CheckpointStorageException("Failed to serialize checkpoint data", e);
        }
        // Consider file paths for different operating systems
        String fileName =
                getStorageParentDirectory()
                        + state.getJobId()
                        + File.separator
                        + getCheckPointName(state);
        Path target = new File(fileName).toPath();

        // The checkpoint is first written to a uniquely owned temporary file that does not match
        // the checkpoint extension, so readers enumerating candidates never observe a checkpoint
        // whose bytes are not published yet.
        Path tempFile;
        try {
            tempFile = writeCheckPointData(datas, target);
        } catch (IOException e) {
            throw new CheckpointStorageException(
                    "Failed to write checkpoint data to file " + fileName, e);
        }

        try {
            publishCheckPointData(tempFile, target);
        } catch (FileAlreadyExistsException e) {
            throw new CheckpointStorageException("Checkpoint file already exists: " + fileName, e);
        } catch (IOException | UnsupportedOperationException e) {
            // This branch covers two distinct publication outcomes. Any IOException already
            // includes {@link java.nio.file.AtomicMoveNotSupportedException} (a
            // FileSystemException raised when a namespace supports neither hard links nor
            // atomic moves, for example certain SMB or FUSE mounts), while a bare
            // UnsupportedOperationException is reported by a filesystem that rejects the
            // fallback link/move operations outright. Both must leave this method wrapped in
            // the declared {@link CheckpointStorageException} with the publication context
            // instead of escaping as a raw RuntimeException that a caller catching the
            // storage exception would miss.
            throw new CheckpointStorageException(
                    "Failed to publish checkpoint data to file " + fileName, e);
        } finally {
            deleteTemporaryFile(tempFile);
        }

        return fileName;
    }

    /**
     * Writes the serialized checkpoint into a temporary file owned by this call and returns it. The
     * temporary file name does not end with the checkpoint extension, so it is never selected as a
     * checkpoint candidate by any reader of this storage. It is created with the process's default
     * file permissions, so the published checkpoint stays readable by a replacement process that
     * runs as a different identity, as it was before the temporary file was introduced.
     */
    Path writeCheckPointData(byte[] datas, Path target) throws IOException {
        Path parent = target.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Path tempFile = createTemporaryFile(parent, target.getFileName().toString());
        try {
            Files.write(tempFile, datas);
            return tempFile;
        } catch (IOException e) {
            deleteTemporaryFile(tempFile);
            throw e;
        }
    }

    /**
     * Creates a uniquely named temporary file next to the checkpoint. {@code Files#createTempFile}
     * is not used because it requests owner-only (0600) permissions on POSIX, which the published
     * checkpoint would then keep; a file created here gets the default permissions a plain file
     * creation gets, exactly like the checkpoint file itself before this temporary file existed.
     */
    private static Path createTemporaryFile(Path parent, String checkPointName) throws IOException {
        Path directory = parent == null ? Paths.get(".") : parent;
        for (int attempt = 0; attempt < 10; attempt++) {
            Path candidate = directory.resolve(checkPointName + "." + UUID.randomUUID() + ".tmp");
            try {
                return Files.createFile(candidate);
            } catch (FileAlreadyExistsException ignored) {
                // A name collision is practically impossible; take another name.
            }
        }
        throw new IOException("Cannot create a temporary checkpoint file in " + directory);
    }

    /**
     * Publishes the completed temporary file under the checkpoint name. An exclusive hard link is
     * the preferred publication primitive: the filesystem creates the checkpoint name only when no
     * file has it yet, so two writers that both saw the name absent can never replace each other's
     * completed checkpoint, which a plain move on Unix does (its existence check and its rename are
     * separate steps). A reader sees either the previous complete checkpoint or the new complete
     * one, never a partial one.
     *
     * <p>Not every namespace can create hard links: {@code localfile} is the code default of {@code
     * checkpoint.storage.type}, and a namespace on vfat/exFAT or on some SMB/FUSE mounts rejects
     * {@code link(2)}. Refusing the publication there would fail every checkpoint of a deployment
     * that worked before, so the storage falls back to an atomic move that is fenced inside this
     * JVM: the target is checked and renamed while holding a striped lock, so two writers of this
     * process still cannot replace each other's completed checkpoint. The fence cannot span
     * processes, which is the same guarantee the in-place write had before the temporary file was
     * introduced. The fallback is logged once at WARN so the weaker cross-process guarantee is
     * visible to operators.
     *
     * <p>A name that is already taken is always refused, and any failure of the fallback keeps its
     * own cause so the caller reports the real filesystem error instead of a hard-link diagnosis.
     */
    void publishCheckPointData(Path tempFile, Path target) throws IOException {
        try {
            createHardLink(tempFile, target);
            return;
        } catch (FileAlreadyExistsException e) {
            throw e;
        } catch (IOException | UnsupportedOperationException e) {
            logHardLinkFallback(target, e);
        }
        publishByMove(tempFile, target);
    }

    /**
     * Publishes the temporary file with an atomic move, fenced by a striped lock so that writers of
     * this process cannot both claim a name they consider free.
     *
     * <p>Kept package-private and overridable so a test can force the filesystems that do not
     * support atomic moves.
     */
    void publishByMove(Path tempFile, Path target) throws IOException {
        synchronized (publicationLock(target)) {
            if (Files.exists(target)) {
                throw new FileAlreadyExistsException(target.toString());
            }
            Files.move(tempFile, target, StandardCopyOption.ATOMIC_MOVE);
        }
    }

    /** Striped lock guarding the non-exclusive publication fallback of a checkpoint name. */
    private static Object publicationLock(Path target) {
        return PUBLICATION_LOCKS[
                Math.floorMod(target.toString().hashCode(), PUBLICATION_LOCKS.length)];
    }

    /** Logs the fallback to a move once per storage instance instead of once per checkpoint. */
    private void logHardLinkFallback(Path target, Exception cause) {
        if (hardLinkFallbackLogged.compareAndSet(false, true)) {
            log.warn(
                    "The filesystem of {} cannot publish a checkpoint through an exclusive hard"
                            + " link ({}). Falling back to an atomic move that is fenced inside this"
                            + " process only; two writers of different processes can still replace"
                            + " each other's checkpoint name.",
                    target,
                    ExceptionUtils.getMessage(cause));
        }
    }

    /**
     * Creates the exclusive link that claims the checkpoint name. Kept separate so a test can force
     * the filesystems that do not support hard links.
     */
    void createHardLink(Path tempFile, Path target) throws IOException {
        Files.createLink(target, tempFile);
    }

    /** Removes a temporary file after it was published or when the write failed. */
    private void deleteTemporaryFile(Path tempFile) {
        if (tempFile == null) {
            return;
        }
        try {
            Files.deleteIfExists(tempFile);
        } catch (IOException e) {
            log.warn("Failed to delete the temporary checkpoint file: {}", tempFile, e);
        }
    }

    /**
     * Lists the checkpoint files of a job directory.
     *
     * <p>Only the directory entries are read and matched against the checkpoint extension; the
     * attributes of an entry are never read. A tree walk that stats every entry aborts with an
     * {@link java.io.UncheckedIOException} as soon as one entry disappears while it walks, and this
     * storage makes that a normal event: the temporary file of a publication lives in the job
     * directory only until the checkpoint name is published, and a retention cycle deletes the
     * checkpoints it no longer keeps. Enumerating by name keeps such an entry out of the result
     * instead of failing the whole call, so a reader never loses the checkpoints that are really
     * there. A file that disappears after it was listed is handled by the caller, which already
     * skips a checkpoint it cannot read.
     *
     * <p>Only a namespace that does not exist holds no checkpoint and reads as an empty result. A
     * namespace that exists but cannot be enumerated is a different situation and is propagated as
     * a {@link CheckpointStorageException}: an empty result would let a restore silently fall back
     * to another source or start without the stored state, and it would let a retention cycle
     * report a successful deletion of checkpoints it never saw, so the coordinator would forget the
     * ids it has to retry.
     *
     * @param directory the job directory of the namespace
     * @param recursive whether the sub directories are searched as well
     * @return the checkpoint files whose names were read from the directory
     * @throws CheckpointStorageException if the directory exists but cannot be enumerated
     */
    private Collection<File> listCheckpointFiles(File directory, boolean recursive)
            throws CheckpointStorageException {
        Collection<File> checkpointFiles = new ArrayList<>();
        File[] entries;
        try {
            entries = listDirectoryEntries(directory);
        } catch (NoSuchFileException e) {
            // The namespace does not exist, so it holds no checkpoint.
            return checkpointFiles;
        } catch (IOException e) {
            throw new CheckpointStorageException(
                    "Failed to list the checkpoint directory " + directory.getAbsolutePath(), e);
        }
        for (File entry : entries) {
            if (entry.getName().endsWith(CHECKPOINT_FILE_SUFFIX)) {
                checkpointFiles.add(entry);
            } else if (recursive && entry.isDirectory()) {
                checkpointFiles.addAll(listCheckpointFiles(entry, true));
            }
        }
        return checkpointFiles;
    }

    /**
     * Reads the entry names of a directory without reading the attributes of an entry, so an entry
     * that disappears while the directory is read cannot fail the enumeration. A directory that
     * cannot be opened or read fails with an {@link IOException}, which keeps a namespace that
     * exists but is unreadable distinguishable from a namespace that does not exist.
     *
     * <p>Kept package-private and overridable so a test can drive the interleaving of a publication
     * and an enumeration.
     *
     * @param directory the directory whose entries are read
     * @return the entries of the directory
     * @throws IOException if the directory cannot be opened or read
     */
    File[] listDirectoryEntries(File directory) throws IOException {
        List<File> entries = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(directory.toPath())) {
            for (Path entry : stream) {
                entries.add(entry.toFile());
            }
        } catch (DirectoryIteratorException e) {
            throw e.getCause();
        }
        return entries.toArray(new File[0]);
    }

    @Override
    public List<PipelineState> getAllCheckpoints(String jobId) throws CheckpointStorageException {
        File filePath = new File(getStorageParentDirectory() + jobId);

        Collection<File> fileList = listCheckpointFiles(filePath, true);
        if (fileList.isEmpty()) {
            log.info("No checkpoint found for this job, the job id is: " + jobId);
            return new ArrayList<>();
        }
        List<PipelineState> states = new ArrayList<>();
        fileList.forEach(
                file -> {
                    try {
                        byte[] data = FileUtils.readFileToByteArray(file);
                        states.add(deserializeCheckPointData(data));
                    } catch (IOException e) {
                        log.error(
                                "Failed to read checkpoint data from file "
                                        + file.getAbsolutePath(),
                                e);
                    }
                });
        return states;
    }

    @Override
    public List<PipelineState> getLatestCheckpoint(String jobId) throws CheckpointStorageException {
        String parentPath = getStorageParentDirectory() + jobId;
        Collection<File> fileList = listCheckpointFiles(new File(parentPath), false);
        if (fileList.isEmpty()) {
            log.info("No checkpoint found for this  job, the job id is: " + jobId);
            return new ArrayList<>();
        }
        Map<String, File> fileMap =
                fileList.stream()
                        .collect(
                                Collectors.toMap(
                                        File::getName, Function.identity(), (v1, v2) -> v2));
        Set<String> latestPipelines = getLatestPipelineNames(fileMap.keySet());
        List<PipelineState> latestPipelineFiles = new ArrayList<>(latestPipelines.size());
        latestPipelines.forEach(
                fileName -> {
                    File file = fileMap.get(fileName);
                    try {
                        byte[] data = FileUtils.readFileToByteArray(file);
                        latestPipelineFiles.add(deserializeCheckPointData(data));
                    } catch (IOException e) {
                        log.error(
                                "Failed to read checkpoint data from file "
                                        + file.getAbsolutePath(),
                                e);
                    }
                });
        if (latestPipelineFiles.isEmpty()) {
            log.info("No checkpoint found for this job,  the job id:{} " + jobId);
        }
        return latestPipelineFiles;
    }

    @Override
    public PipelineState getLatestCheckpointByJobIdAndPipelineId(String jobId, String pipelineId)
            throws CheckpointStorageException {

        String parentPath = getStorageParentDirectory() + jobId;
        Collection<File> fileList = listCheckpointFiles(new File(parentPath), false);
        if (fileList.isEmpty()) {
            log.info("No checkpoint found for job, job id is: " + jobId);
            return null;
        }
        List<String> fileNames = fileList.stream().map(File::getName).collect(Collectors.toList());

        String latestFileName =
                getLatestCheckpointFileNameByJobIdAndPipelineId(fileNames, pipelineId);

        AtomicReference<PipelineState> latestFile = new AtomicReference<>(null);
        fileList.forEach(
                file -> {
                    String fileName = file.getName();
                    if (fileName.equals(latestFileName)) {
                        try {
                            byte[] data = FileUtils.readFileToByteArray(file);
                            latestFile.set(deserializeCheckPointData(data));
                        } catch (IOException e) {
                            log.error(
                                    "read checkpoint data from file " + file.getAbsolutePath(), e);
                        }
                    }
                });

        if (latestFile.get() == null) {
            log.info(
                    "No checkpoint found for this job, the job id is: "
                            + jobId
                            + ", pipeline id is: "
                            + pipelineId);
            return null;
        }
        return latestFile.get();
    }

    @Override
    public List<PipelineState> getCheckpointsByJobIdAndPipelineId(String jobId, String pipelineId)
            throws CheckpointStorageException {
        String parentPath = getStorageParentDirectory() + jobId;
        Collection<File> fileList = listCheckpointFiles(new File(parentPath), false);
        if (fileList.isEmpty()) {
            log.info("No checkpoint found for this job, the job id is: " + jobId);
            return new ArrayList<>();
        }

        List<PipelineState> pipelineStates = new ArrayList<>();
        fileList.forEach(
                file -> {
                    String filePipelineId = getPipelineIdByFileName(file.getName());
                    if (pipelineId.equals(filePipelineId)) {
                        try {
                            byte[] data = FileUtils.readFileToByteArray(file);
                            pipelineStates.add(deserializeCheckPointData(data));
                        } catch (IOException e) {
                            log.error(
                                    "Failed to read checkpoint data from file "
                                            + file.getAbsolutePath(),
                                    e);
                        }
                    }
                });
        return pipelineStates;
    }

    @Override
    public void deleteCheckpoint(String jobId) {
        String jobPath = getStorageParentDirectory() + jobId;
        File file = new File(jobPath);
        try {
            FileUtils.deleteDirectory(file);
        } catch (IOException e) {
            log.warn("Failed to delete checkpoint directory " + jobPath, e);
        }
    }

    @Override
    public PipelineState getCheckpoint(String jobId, String pipelineId, String checkpointId)
            throws CheckpointStorageException {
        String parentPath = getStorageParentDirectory() + jobId;
        Collection<File> fileList = listCheckpointFiles(new File(parentPath), false);
        if (fileList.isEmpty()) {
            log.info("No checkpoint found for this job,  the job id is: " + jobId);
            return null;
        }
        for (File file : fileList) {
            String fileName = file.getName();
            if (pipelineId.equals(getPipelineIdByFileName(fileName))
                    && checkpointId.equals(getCheckpointIdByFileName(fileName))) {
                try {
                    byte[] data = FileUtils.readFileToByteArray(file);
                    return deserializeCheckPointData(data);
                } catch (Exception e) {
                    log.error(
                            "Failed to read checkpoint {} for job {}, pipeline {}",
                            checkpointId,
                            jobId,
                            pipelineId,
                            e);
                }
            }
        }
        throw new CheckpointStorageException(
                String.format(
                        "No checkpoint found, job(%s), pipeline(%s), checkpoint(%s)",
                        jobId, pipelineId, checkpointId));
    }

    @Override
    public synchronized void deleteCheckpoint(String jobId, String pipelineId, String checkpointId)
            throws CheckpointStorageException {
        String parentPath = getStorageParentDirectory() + jobId;
        Collection<File> fileList = listCheckpointFiles(new File(parentPath), false);
        if (fileList.isEmpty()) {
            throw new CheckpointStorageException("No checkpoint found for job " + jobId);
        }
        fileList.forEach(
                file -> {
                    String fileName = file.getName();
                    if (pipelineId.equals(getPipelineIdByFileName(fileName))
                            && checkpointId.equals(getCheckpointIdByFileName(fileName))) {
                        try {
                            FileUtils.delete(file);
                        } catch (Exception e) {
                            log.error(
                                    "Failed to delete checkpoint {} for job {}, pipeline {}",
                                    checkpointId,
                                    jobId,
                                    pipelineId,
                                    e);
                        }
                    }
                });
    }

    @Override
    public void deleteCheckpoint(String jobId, String pipelineId, List<String> checkpointIdList)
            throws CheckpointStorageException {
        String parentPath = getStorageParentDirectory() + jobId;
        Collection<File> fileList = listCheckpointFiles(new File(parentPath), false);
        // A requested checkpoint that is already absent counts as deleted: the retention ledger
        // keeps its ids until a delete cycle succeeds, so a retry after a partially successful
        // cycle must not fail on the files that cycle already removed. An empty namespace
        // therefore means every requested file is gone, not that the request was invalid.
        List<String> failedCheckpointIds = new ArrayList<>();
        // The requested ids are matched against every file of the namespace, so a membership set
        // keeps one delete call linear in the number of files instead of quadratic in the size of
        // the requested batch.
        Set<String> requestedCheckpointIds = new HashSet<>(checkpointIdList);
        fileList.forEach(
                file -> {
                    String fileName = file.getName();
                    String checkpointIdByFileName = getCheckpointIdByFileName(fileName);
                    if (pipelineId.equals(getPipelineIdByFileName(fileName))
                            && requestedCheckpointIds.contains(checkpointIdByFileName)) {
                        try {
                            FileUtils.delete(file);
                        } catch (Exception e) {
                            failedCheckpointIds.add(checkpointIdByFileName);
                            log.error(
                                    "Failed to delete checkpoint {} for job {}, pipeline {}",
                                    checkpointIdByFileName,
                                    jobId,
                                    pipelineId,
                                    e);
                        }
                    }
                });
        if (!failedCheckpointIds.isEmpty()) {
            // The caller may only drop the ids from its retention ledger when the files are really
            // gone, so an incomplete deletion has to surface as a failure instead of a normal
            // return.
            throw new CheckpointStorageException(
                    String.format(
                            "Failed to delete the checkpoint files %s of job %s, pipeline %s. They stay in the retention ledger and the next retention cycle retries them.",
                            failedCheckpointIds, jobId, pipelineId));
        }
    }

    @Override
    public void deleteCheckpointByStorageNames(
            String jobId, String pipelineId, List<String> storageNames)
            throws CheckpointStorageException {
        // The names are the paths storeCheckPoint returned, so every file is deleted directly
        // without enumerating the job namespace: the work of one call is linear in the size of
        // the request, which keeps a retention cycle bounded even while the namespace grows
        // during a deletion outage.
        List<String> failedStorageNames = new ArrayList<>();
        for (String storageName : storageNames) {
            try {
                // A requested checkpoint that is already absent counts as deleted: the retention
                // ledger keeps its names until a delete cycle succeeds, so a retry after a
                // partially successful cycle must not fail on the files that cycle already
                // removed.
                Files.deleteIfExists(new File(storageName).toPath());
            } catch (Exception e) {
                failedStorageNames.add(storageName);
                log.error(
                        "Failed to delete the checkpoint file {} of job {}, pipeline {}",
                        storageName,
                        jobId,
                        pipelineId,
                        e);
            }
        }
        if (!failedStorageNames.isEmpty()) {
            // The caller may only drop the names from its retention ledger when the files are
            // really gone, so an incomplete deletion has to surface as a failure instead of a
            // normal return.
            throw new CheckpointStorageException(
                    String.format(
                            "Failed to delete the checkpoint files %s of job %s, pipeline %s. They stay in the retention ledger and the next retention cycle retries them.",
                            failedStorageNames, jobId, pipelineId));
        }
    }
}
