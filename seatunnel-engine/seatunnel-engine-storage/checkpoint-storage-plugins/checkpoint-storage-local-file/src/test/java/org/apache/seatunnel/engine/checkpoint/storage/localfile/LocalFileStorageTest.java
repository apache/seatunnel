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

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;

import org.apache.commons.io.FileUtils;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;

import java.io.File;
import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.condition.OS.LINUX;
import static org.junit.jupiter.api.condition.OS.MAC;

@EnabledOnOs({LINUX, MAC})
public class LocalFileStorageTest {

    private static LocalFileStorage STORAGE = new LocalFileStorage(null);
    private static final String JOB_ID = "chris";

    @BeforeAll
    public static void setup() throws CheckpointStorageException {
        PipelineState pipelineState =
                PipelineState.builder()
                        .jobId(JOB_ID)
                        .pipelineId(1)
                        .checkpointId(1)
                        .states(new byte[0])
                        .build();
        STORAGE.storeCheckPoint(pipelineState);
        pipelineState.setCheckpointId(2);
        STORAGE.storeCheckPoint(pipelineState);
        pipelineState.setPipelineId(2);
        pipelineState.setCheckpointId(3);
        STORAGE.storeCheckPoint(pipelineState);
    }

    @Test
    public void testGetAllCheckpoints() throws CheckpointStorageException {

        List<PipelineState> pipelineStates = STORAGE.getAllCheckpoints(JOB_ID);
        Assertions.assertEquals(3, pipelineStates.size());
    }

    @Test
    public void testGetLatestCheckpoints() throws CheckpointStorageException {
        List<PipelineState> pipelineStates = STORAGE.getLatestCheckpoint(JOB_ID);
        Assertions.assertEquals(2, pipelineStates.size());
    }

    @Test
    public void testGetLatestCheckpointByJobIdAndPipelineId() throws CheckpointStorageException {
        PipelineState state = STORAGE.getLatestCheckpointByJobIdAndPipelineId(JOB_ID, "1");
        Assertions.assertEquals(2, state.getCheckpointId());
    }

    @Test
    public void testGetCheckpointsByJobIdAndPipelineId() throws CheckpointStorageException {
        List<PipelineState> state = STORAGE.getCheckpointsByJobIdAndPipelineId(JOB_ID, "1");
        Assertions.assertEquals(2, state.size());
    }

    @Test
    public void testFailedWriteDoesNotLeaveACandidateFile() throws Exception {
        String jobId = "failed-write-job-" + System.nanoTime();
        LocalFileStorage storage =
                new LocalFileStorage(null) {
                    @Override
                    Path writeCheckPointData(byte[] datas, Path target) throws IOException {
                        // The write fails after the temporary file was created and partially
                        // filled. The temporary file never enters the checkpoint namespace.
                        Path tempFile = super.writeCheckPointData(datas, target);
                        FileUtils.writeByteArrayToFile(tempFile.toFile(), new byte[] {1, 2, 3});
                        throw new IOException("injected write failure");
                    }
                };
        File jobDir = new File(storage.getStorageParentDirectory() + jobId);
        FileUtils.forceMkdir(jobDir);
        try {
            PipelineState state =
                    PipelineState.builder()
                            .jobId(jobId)
                            .pipelineId(1)
                            .checkpointId(1)
                            .states(new byte[0])
                            .build();

            CheckpointStorageException failure =
                    Assertions.assertThrows(
                            CheckpointStorageException.class, () -> storage.storeCheckPoint(state));

            Assertions.assertTrue(
                    failure.getMessage().startsWith("Failed to write checkpoint data to file"));
            Assertions.assertEquals("injected write failure", failure.getCause().getMessage());
            // No half-written checkpoint is visible to readers.
            Assertions.assertTrue(storage.getAllCheckpoints(jobId).isEmpty());
        } finally {
            FileUtils.deleteDirectory(jobDir);
        }
    }

    /**
     * A reader that runs while a writer is still writing must keep seeing the previous complete
     * checkpoint. The new checkpoint only appears once its bytes are published under the checkpoint
     * name, so a reservation can never be selected as the newest and unreadable candidate.
     */
    @Test
    public void testUnpublishedCheckpointIsNotVisibleToReaders() throws Exception {
        String jobId = "unpublished-checkpoint-" + System.nanoTime();
        CountDownLatch bytesWritten = new CountDownLatch(1);
        CountDownLatch publish = new CountDownLatch(1);
        AtomicBoolean pausePublish = new AtomicBoolean(false);
        AtomicLong nameTimestamp = new AtomicLong(0L);
        LocalFileStorage storage =
                new LocalFileStorage(null) {
                    @Override
                    void publishCheckPointData(Path tempFile, Path target) throws IOException {
                        if (!pausePublish.get()) {
                            super.publishCheckPointData(tempFile, target);
                            return;
                        }
                        bytesWritten.countDown();
                        try {
                            Assertions.assertTrue(
                                    publish.await(30, TimeUnit.SECONDS),
                                    "the test must release the publication");
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException("interrupted while pausing publication", e);
                        }
                        super.publishCheckPointData(tempFile, target);
                    }

                    @Override
                    public String getCheckPointName(PipelineState state) {
                        // The checkpoint name is ordered by its store timestamp, so the fixture
                        // controls that timestamp instead of sleeping: two writes inside the same
                        // millisecond would otherwise leave the order to the random name segment
                        // and the reader could select the previous checkpoint.
                        String name = super.getCheckPointName(state);
                        long timestamp =
                                nameTimestamp.updateAndGet(
                                        previous ->
                                                Math.max(System.currentTimeMillis(), previous + 1));
                        return timestamp + name.substring(name.indexOf(FILE_NAME_SPLIT));
                    }
                };
        FileUtils.forceMkdir(new File(storage.getStorageParentDirectory() + jobId));
        PipelineState previous =
                PipelineState.builder()
                        .jobId(jobId)
                        .pipelineId(1)
                        .checkpointId(1)
                        .states(new byte[] {1})
                        .build();
        storage.storeCheckPoint(previous);

        PipelineState next =
                PipelineState.builder()
                        .jobId(jobId)
                        .pipelineId(1)
                        .checkpointId(2)
                        .states(new byte[] {2})
                        .build();
        AtomicReference<Throwable> writerFailure = new AtomicReference<>();
        Thread writer =
                new Thread(
                        () -> {
                            try {
                                storage.storeCheckPoint(next);
                            } catch (Throwable t) {
                                writerFailure.set(t);
                            }
                        },
                        "unpublished-checkpoint-writer");
        pausePublish.set(true);
        writer.setDaemon(true);
        writer.start();

        try {
            Assertions.assertTrue(
                    bytesWritten.await(30, TimeUnit.SECONDS),
                    "the writer must reach the publication step");

            // While the bytes only exist in the temporary file, the latest readable checkpoint is
            // still the previous one and the incomplete checkpoint is not a candidate.
            PipelineState latest = storage.getLatestCheckpointByJobIdAndPipelineId(jobId, "1");
            Assertions.assertEquals(1, latest.getCheckpointId());
            List<PipelineState> visible = storage.getAllCheckpoints(jobId);
            Assertions.assertEquals(1, visible.size());
            Assertions.assertEquals(1, visible.get(0).getCheckpointId());
        } finally {
            // A failing assertion must not leave the paused writer waiting for the publication.
            publish.countDown();
            writer.join(TimeUnit.SECONDS.toMillis(30));
        }
        Assertions.assertFalse(writer.isAlive(), "the writer must finish after publication");
        Assertions.assertNull(
                writerFailure.get(), () -> "the writer failed: " + writerFailure.get());

        PipelineState latest = storage.getLatestCheckpointByJobIdAndPipelineId(jobId, "1");
        Assertions.assertEquals(2, latest.getCheckpointId());
        Assertions.assertEquals(2, storage.getAllCheckpoints(jobId).size());
        storage.deleteCheckpoint(jobId);
    }

    @Test
    public void testFailedWriteDoesNotTruncateAnExistingCheckpoint() throws Exception {
        String jobId = "same-destination-" + System.nanoTime();
        String checkpointName = "fixed-name.ser";
        LocalFileStorage storage =
                new LocalFileStorage(null) {
                    @Override
                    public String getCheckPointName(PipelineState state) {
                        // Force both writers onto the same destination so the publication
                        // boundary is exercised instead of a random-name collision.
                        return checkpointName;
                    }
                };
        File jobDir = new File(storage.getStorageParentDirectory() + jobId);
        FileUtils.forceMkdir(jobDir);
        try {
            // A completed checkpoint of another writer already occupies the destination.
            File existing = new File(jobDir, checkpointName);
            byte[] completed = new byte[] {4, 2};
            FileUtils.writeByteArrayToFile(existing, completed);
            PipelineState state =
                    PipelineState.builder()
                            .jobId(jobId)
                            .pipelineId(1)
                            .checkpointId(1)
                            .states(new byte[0])
                            .build();

            CheckpointStorageException failure =
                    Assertions.assertThrows(
                            CheckpointStorageException.class, () -> storage.storeCheckPoint(state));

            Assertions.assertTrue(
                    failure.getMessage().startsWith("Checkpoint file already exists"));
            // The occupied destination is neither truncated nor deleted.
            Assertions.assertArrayEquals(completed, FileUtils.readFileToByteArray(existing));
            // The failed write leaves no second checkpoint candidate behind.
            Assertions.assertEquals(
                    1, FileUtils.listFiles(jobDir, new String[] {"ser"}, false).size());
        } finally {
            FileUtils.deleteDirectory(jobDir);
        }
    }

    @Test
    public void testFailedWriteKeepsEarlierCheckpoints() throws Exception {
        String jobId = "failed-write-keeps-earlier-" + System.nanoTime();
        AtomicBoolean failNextWrite = new AtomicBoolean(false);
        LocalFileStorage storage =
                new LocalFileStorage(null) {
                    @Override
                    Path writeCheckPointData(byte[] datas, Path target) throws IOException {
                        if (failNextWrite.get()) {
                            Path tempFile = super.writeCheckPointData(datas, target);
                            FileUtils.writeByteArrayToFile(tempFile.toFile(), new byte[] {9});
                            throw new IOException("injected write failure");
                        }
                        return super.writeCheckPointData(datas, target);
                    }
                };
        FileUtils.forceMkdir(new File(storage.getStorageParentDirectory() + jobId));
        try {
            PipelineState stored =
                    PipelineState.builder()
                            .jobId(jobId)
                            .pipelineId(1)
                            .checkpointId(1)
                            .states(new byte[0])
                            .build();
            storage.storeCheckPoint(stored);

            failNextWrite.set(true);
            PipelineState failed =
                    PipelineState.builder()
                            .jobId(jobId)
                            .pipelineId(1)
                            .checkpointId(2)
                            .states(new byte[0])
                            .build();
            Assertions.assertThrows(
                    CheckpointStorageException.class, () -> storage.storeCheckPoint(failed));

            List<PipelineState> remaining = storage.getAllCheckpoints(jobId);
            Assertions.assertEquals(1, remaining.size());
            Assertions.assertEquals(1, remaining.get(0).getCheckpointId());
        } finally {
            // An aborted run must not leave checkpoints behind in the shared default namespace.
            storage.deleteCheckpoint(jobId);
        }
    }

    /**
     * Two writers that both saw the checkpoint name absent must not replace each other's completed
     * checkpoint. The publication is exclusive, so exactly one writer publishes and the other fails
     * with the existing-checkpoint error instead of overwriting the winner's bytes.
     */
    @Test
    public void testOverlappingWritersKeepOneCompleteCheckpoint() throws Exception {
        String jobId = "overlapping-publication-" + System.nanoTime();
        String checkpointName = "same-name.ser";
        CyclicBarrier bothWroteTheirBytes = new CyclicBarrier(2);
        LocalFileStorage storage =
                new LocalFileStorage(null) {
                    @Override
                    public String getCheckPointName(PipelineState state) {
                        return checkpointName;
                    }

                    @Override
                    Path writeCheckPointData(byte[] datas, Path target) throws IOException {
                        Path tempFile = super.writeCheckPointData(datas, target);
                        try {
                            bothWroteTheirBytes.await(30, TimeUnit.SECONDS);
                        } catch (Exception e) {
                            throw new IOException("the writers were not released together", e);
                        }
                        return tempFile;
                    }
                };
        File jobDir = new File(storage.getStorageParentDirectory() + jobId);
        FileUtils.forceMkdir(jobDir);
        try {
            AtomicInteger published = new AtomicInteger();
            AtomicInteger nextPipelineId = new AtomicInteger();
            AtomicInteger rejected = new AtomicInteger();
            AtomicReference<String> rejectionMessage = new AtomicReference<>();
            Runnable writer =
                    () -> {
                        PipelineState state =
                                PipelineState.builder()
                                        .jobId(jobId)
                                        .pipelineId(nextPipelineId.incrementAndGet())
                                        .checkpointId(1)
                                        .states(new byte[] {1})
                                        .build();
                        try {
                            storage.storeCheckPoint(state);
                            published.incrementAndGet();
                        } catch (CheckpointStorageException e) {
                            rejected.incrementAndGet();
                            rejectionMessage.set(e.getMessage());
                        }
                    };
            Thread first = new Thread(writer, "overlapping-writer-1");
            Thread second = new Thread(writer, "overlapping-writer-2");
            first.setDaemon(true);
            second.setDaemon(true);
            first.start();
            second.start();
            first.join(TimeUnit.SECONDS.toMillis(60));
            second.join(TimeUnit.SECONDS.toMillis(60));

            Assertions.assertEquals(1, published.get(), "exactly one writer must publish");
            Assertions.assertEquals(1, rejected.get(), "the other writer must not replace it");
            Assertions.assertTrue(
                    rejectionMessage.get().startsWith("Checkpoint file already exists"),
                    rejectionMessage.get());
            Assertions.assertEquals(1, storage.getAllCheckpoints(jobId).size());
        } finally {
            // An aborted run must not leave a published checkpoint behind for the next one.
            FileUtils.deleteDirectory(jobDir);
        }
    }

    /**
     * A filesystem without hard links cannot claim the checkpoint name atomically, but refusing the
     * publication would fail every checkpoint of a namespace that stored them before. The storage
     * falls back to an atomic move fenced inside this process, so the checkpoint is still published
     * complete and a second writer of this process still cannot replace it.
     */
    @Test
    public void testPublicationWithoutHardLinksFallsBackToAnAtomicMove() throws Exception {
        String jobId = "hard-links-unsupported-" + System.nanoTime();
        String checkpointName = "same-name.ser";
        LocalFileStorage storage =
                new LocalFileStorage(null) {
                    @Override
                    public String getCheckPointName(PipelineState state) {
                        return checkpointName;
                    }

                    @Override
                    void createHardLink(Path tempFile, Path target) {
                        throw new UnsupportedOperationException(
                                "this test volume does not support hard links");
                    }
                };
        File jobDir = new File(storage.getStorageParentDirectory() + jobId);
        FileUtils.forceMkdir(jobDir);
        try {
            PipelineState state =
                    PipelineState.builder()
                            .jobId(jobId)
                            .pipelineId(1)
                            .checkpointId(1)
                            .states(new byte[] {1})
                            .build();

            String stored = storage.storeCheckPoint(state);

            Assertions.assertTrue(new File(stored).exists());
            Assertions.assertEquals(1, storage.getAllCheckpoints(jobId).size());
            Assertions.assertArrayEquals(
                    new byte[] {1}, storage.getAllCheckpoints(jobId).get(0).getStates());
            Assertions.assertEquals(0, temporaryFiles(jobDir).length);

            // A second writer of this process that targets the same name is still refused.
            CheckpointStorageException failure =
                    Assertions.assertThrows(
                            CheckpointStorageException.class, () -> storage.storeCheckPoint(state));
            Assertions.assertTrue(
                    failure.getMessage().startsWith("Checkpoint file already exists"),
                    failure.getMessage());
            Assertions.assertEquals(1, storage.getAllCheckpoints(jobId).size());
            Assertions.assertArrayEquals(
                    new byte[] {1}, storage.getAllCheckpoints(jobId).get(0).getStates());
            Assertions.assertEquals(0, temporaryFiles(jobDir).length);
        } finally {
            FileUtils.deleteDirectory(jobDir);
        }
    }

    /**
     * The move fallback is fenced by a striped lock, so two overlapping writers of this process
     * still cannot both publish the checkpoint name they both consider free.
     */
    @Test
    public void testOverlappingWritersWithoutHardLinksKeepOneCompleteCheckpoint() throws Exception {
        String jobId = "overlapping-publication-no-links-" + System.nanoTime();
        String checkpointName = "same-name.ser";
        CyclicBarrier bothWroteTheirBytes = new CyclicBarrier(2);
        LocalFileStorage storage =
                new LocalFileStorage(null) {
                    @Override
                    public String getCheckPointName(PipelineState state) {
                        return checkpointName;
                    }

                    @Override
                    void createHardLink(Path tempFile, Path target) {
                        throw new UnsupportedOperationException(
                                "this test volume does not support hard links");
                    }

                    @Override
                    Path writeCheckPointData(byte[] datas, Path target) throws IOException {
                        Path tempFile = super.writeCheckPointData(datas, target);
                        try {
                            bothWroteTheirBytes.await(30, TimeUnit.SECONDS);
                        } catch (Exception e) {
                            throw new IOException("the writers were not released together", e);
                        }
                        return tempFile;
                    }
                };
        File jobDir = new File(storage.getStorageParentDirectory() + jobId);
        FileUtils.forceMkdir(jobDir);
        try {
            AtomicInteger published = new AtomicInteger();
            AtomicInteger rejected = new AtomicInteger();
            AtomicReference<String> rejectionMessage = new AtomicReference<>();
            Runnable writer =
                    () -> {
                        PipelineState state =
                                PipelineState.builder()
                                        .jobId(jobId)
                                        .pipelineId(1)
                                        .checkpointId(1)
                                        .states(new byte[] {1})
                                        .build();
                        try {
                            storage.storeCheckPoint(state);
                            published.incrementAndGet();
                        } catch (CheckpointStorageException e) {
                            rejected.incrementAndGet();
                            rejectionMessage.set(e.getMessage());
                        }
                    };
            Thread first = new Thread(writer, "overlapping-move-writer-1");
            Thread second = new Thread(writer, "overlapping-move-writer-2");
            first.setDaemon(true);
            second.setDaemon(true);
            first.start();
            second.start();
            first.join(TimeUnit.SECONDS.toMillis(60));
            second.join(TimeUnit.SECONDS.toMillis(60));

            Assertions.assertEquals(1, published.get(), "exactly one writer must publish");
            Assertions.assertEquals(1, rejected.get(), "the other writer must not replace it");
            Assertions.assertTrue(
                    rejectionMessage.get().startsWith("Checkpoint file already exists"),
                    rejectionMessage.get());
            Assertions.assertEquals(1, storage.getAllCheckpoints(jobId).size());
            Assertions.assertEquals(0, temporaryFiles(jobDir).length);
        } finally {
            FileUtils.deleteDirectory(jobDir);
        }
    }

    private static File[] temporaryFiles(File jobDir) {
        File[] leftovers = jobDir.listFiles((dir, name) -> name.endsWith(".tmp"));
        Assertions.assertNotNull(leftovers);
        return leftovers;
    }

    /**
     * The published checkpoint has the default permissions of a new regular file, not the
     * owner-only permissions of a temporary file, so a replacement process that runs as a different
     * identity can still read the checkpoint directory.
     */
    @Test
    public void testPublishedCheckpointKeepsTheDefaultFilePermissions() throws Exception {
        String jobId = "published-permissions-" + System.nanoTime();
        File jobDir = new File(STORAGE.getStorageParentDirectory() + jobId);
        FileUtils.forceMkdir(jobDir);
        Path reference = Files.createFile(jobDir.toPath().resolve("default-permissions.probe"));
        Set<PosixFilePermission> defaultPermissions = Files.getPosixFilePermissions(reference);
        Files.delete(reference);

        PipelineState state =
                PipelineState.builder()
                        .jobId(jobId)
                        .pipelineId(1)
                        .checkpointId(1)
                        .states(new byte[] {7})
                        .build();
        String stored = STORAGE.storeCheckPoint(state);

        Assertions.assertEquals(
                defaultPermissions,
                Files.getPosixFilePermissions(new File(stored).toPath()),
                "the published checkpoint must keep the default file permissions");
        STORAGE.deleteCheckpoint(jobId);
    }

    /**
     * The retention ledger may only drop an id once its file is really gone, so the batch delete of
     * the default storage has to surface a real deletion failure instead of logging it and
     * returning normally. The failure is produced below the production code path (the real {@code
     * FileUtils.delete} inside a read-only directory), and a retry after a partially successful
     * cycle must stay idempotent for the files that are already absent.
     */
    @Test
    public void testBatchDeleteSurfacesARealFailureAndRetriesIdempotently() throws Exception {
        String jobId = "batch-delete-failure-" + System.nanoTime();
        LocalFileStorage storage = new LocalFileStorage(null);
        File jobDir = new File(storage.getStorageParentDirectory() + jobId);
        FileUtils.forceMkdir(jobDir);
        try {
            for (int checkpointId = 1; checkpointId <= 2; checkpointId++) {
                storage.storeCheckPoint(
                        PipelineState.builder()
                                .jobId(jobId)
                                .pipelineId(1)
                                .checkpointId(checkpointId)
                                .states(new byte[0])
                                .build());
            }

            // Probe that this environment really refuses a delete inside a read-only directory;
            // a privileged user would make the failure impossible to produce.
            Path probe = Files.createFile(jobDir.toPath().resolve("delete-probe"));
            Assertions.assertTrue(jobDir.setWritable(false, false));
            boolean deleteRefused;
            try {
                Files.delete(probe);
                deleteRefused = false;
            } catch (IOException expected) {
                deleteRefused = true;
            } finally {
                jobDir.setWritable(true, false);
                Files.deleteIfExists(probe);
            }
            Assumptions.assumeTrue(
                    deleteRefused, "this environment cannot produce a real deletion failure");

            Assertions.assertTrue(jobDir.setWritable(false, false));
            CheckpointStorageException failure =
                    Assertions.assertThrows(
                            CheckpointStorageException.class,
                            () -> storage.deleteCheckpoint(jobId, "1", Arrays.asList("1", "2")));
            Assertions.assertTrue(
                    failure.getMessage().startsWith("Failed to delete the checkpoint files"),
                    "an incomplete deletion must surface as a failure: " + failure.getMessage());
            Assertions.assertEquals(
                    2,
                    storage.getCheckpointsByJobIdAndPipelineId(jobId, "1").size(),
                    "a failed deletion must leave both files on disk");

            // A retry must not fail on the ids a previous cycle already removed.
            Assertions.assertTrue(jobDir.setWritable(true, false));
            storage.deleteCheckpoint(jobId, "1", Collections.singletonList("1"));
            Assertions.assertEquals(
                    1,
                    storage.getCheckpointsByJobIdAndPipelineId(jobId, "1").size(),
                    "the first checkpoint must be gone after a successful delete");

            Assertions.assertTrue(jobDir.setWritable(false, false));
            CheckpointStorageException partialFailure =
                    Assertions.assertThrows(
                            CheckpointStorageException.class,
                            () -> storage.deleteCheckpoint(jobId, "1", Arrays.asList("1", "2")));
            Assertions.assertTrue(
                    partialFailure.getMessage().contains("[2]"),
                    "only the file that is still present may be reported: "
                            + partialFailure.getMessage());
            Assertions.assertFalse(
                    partialFailure.getMessage().contains("[1"),
                    "an already deleted id must not be reported as a failure: "
                            + partialFailure.getMessage());

            Assertions.assertTrue(jobDir.setWritable(true, false));
            storage.deleteCheckpoint(jobId, "1", Arrays.asList("1", "2"));
            Assertions.assertTrue(
                    storage.getCheckpointsByJobIdAndPipelineId(jobId, "1").isEmpty(),
                    "the retry must delete the remaining file");
        } finally {
            jobDir.setWritable(true, false);
            storage.deleteCheckpoint(jobId);
        }
    }

    /**
     * The retention ledger hands the storage names {@code storeCheckPoint} returned to {@code
     * deleteCheckpointByStorageNames}, so the delete is name-indexed: it removes exactly the named
     * files without enumerating the job namespace, and a retry after a partially successful cycle
     * must stay idempotent for the files that are already absent.
     */
    @Test
    public void testDeleteByStorageNamesIsNameIndexedAndIdempotent() throws Exception {
        String jobId = "batch-delete-by-names-" + System.nanoTime();
        LocalFileStorage storage = new LocalFileStorage(null);
        File jobDir = new File(storage.getStorageParentDirectory() + jobId);
        FileUtils.forceMkdir(jobDir);
        try {
            List<String> storageNames = new ArrayList<>();
            for (int checkpointId = 1; checkpointId <= 3; checkpointId++) {
                storageNames.add(
                        storage.storeCheckPoint(
                                PipelineState.builder()
                                        .jobId(jobId)
                                        .pipelineId(1)
                                        .checkpointId(checkpointId)
                                        .states(new byte[0])
                                        .build()));
            }
            Assertions.assertEquals(
                    3, storage.getCheckpointsByJobIdAndPipelineId(jobId, "1").size());

            // The delete receives the recorded names, so exactly the named files disappear while
            // the others stay untouched.
            storage.deleteCheckpointByStorageNames(
                    jobId, "1", Arrays.asList(storageNames.get(0), storageNames.get(1)));
            Assertions.assertFalse(new File(storageNames.get(0)).exists());
            Assertions.assertFalse(new File(storageNames.get(1)).exists());
            Assertions.assertTrue(
                    new File(storageNames.get(2)).exists(), "an unnamed file must stay on disk");
            Assertions.assertEquals(
                    1, storage.getCheckpointsByJobIdAndPipelineId(jobId, "1").size());

            // A retry after a partially successful cycle must not fail on the files the cycle
            // already removed: an absent name counts as deleted.
            Assertions.assertDoesNotThrow(
                    () ->
                            storage.deleteCheckpointByStorageNames(
                                    jobId, "1", Collections.singletonList(storageNames.get(0))));

            // Probe that this environment really refuses a delete inside a read-only directory; a
            // privileged user would make the failure impossible to produce.
            Path probe = Files.createFile(jobDir.toPath().resolve("delete-probe"));
            Assertions.assertTrue(jobDir.setWritable(false, false));
            boolean deleteRefused;
            try {
                Files.delete(probe);
                deleteRefused = false;
            } catch (IOException expected) {
                deleteRefused = true;
            } finally {
                jobDir.setWritable(true, false);
                Files.deleteIfExists(probe);
            }
            Assumptions.assumeTrue(
                    deleteRefused, "this environment cannot produce a real deletion failure");

            Assertions.assertTrue(jobDir.setWritable(false, false));
            try {
                CheckpointStorageException failure =
                        Assertions.assertThrows(
                                CheckpointStorageException.class,
                                () ->
                                        storage.deleteCheckpointByStorageNames(
                                                jobId,
                                                "1",
                                                Arrays.asList(
                                                        storageNames.get(0), storageNames.get(2))));
                Assertions.assertTrue(
                        failure.getMessage().startsWith("Failed to delete the checkpoint files"),
                        "an incomplete deletion must surface as a failure: "
                                + failure.getMessage());
                Assertions.assertTrue(
                        failure.getMessage().contains(storageNames.get(2)),
                        "only the file that is still present may be reported: "
                                + failure.getMessage());
                Assertions.assertFalse(
                        failure.getMessage().contains(storageNames.get(0)),
                        "an already deleted name must not be reported as a failure: "
                                + failure.getMessage());
                Assertions.assertTrue(
                        new File(storageNames.get(2)).exists(),
                        "the file that could not be deleted must still be on disk");
            } finally {
                jobDir.setWritable(true, false);
            }
        } finally {
            jobDir.setWritable(true, false);
            storage.deleteCheckpoint(jobId);
        }
    }

    /**
     * A namespace that supports neither hard links nor atomic moves, for example certain SMB or
     * FUSE mounts, makes the publication fallback throw {@link AtomicMoveNotSupportedException}.
     * The store call has to fail closed with the declared {@link CheckpointStorageException}
     * instead of leaking the raw {@code RuntimeException}, and it must not leave a candidate file
     * behind.
     */
    @Test
    public void testPublicationWithoutHardLinksOrAtomicMovesFailsClosed() throws Exception {
        String jobId = "publication-unsupported-" + System.nanoTime();
        LocalFileStorage storage =
                new LocalFileStorage(null) {
                    @Override
                    public String getCheckPointName(PipelineState state) {
                        return "same-name.ser";
                    }

                    @Override
                    void createHardLink(Path tempFile, Path target) {
                        throw new UnsupportedOperationException(
                                "this test volume does not support hard links");
                    }

                    @Override
                    void publishByMove(Path tempFile, Path target) throws IOException {
                        throw new AtomicMoveNotSupportedException(
                                target.toString(),
                                target.toString(),
                                "this test volume does not support atomic moves");
                    }
                };
        File jobDir = new File(storage.getStorageParentDirectory() + jobId);
        FileUtils.forceMkdir(jobDir);
        try {
            CheckpointStorageException failure =
                    Assertions.assertThrows(
                            CheckpointStorageException.class,
                            () ->
                                    storage.storeCheckPoint(
                                            PipelineState.builder()
                                                    .jobId(jobId)
                                                    .pipelineId(1)
                                                    .checkpointId(1)
                                                    .states(new byte[0])
                                                    .build()));
            Assertions.assertTrue(
                    failure.getMessage().startsWith("Failed to publish checkpoint data"),
                    "the publication failure must keep its context: " + failure.getMessage());
            Assertions.assertTrue(
                    failure.getCause() instanceof AtomicMoveNotSupportedException,
                    "the cause must be the filesystem's move rejection: " + failure.getCause());
            Assertions.assertTrue(
                    storage.getAllCheckpoints(jobId).isEmpty(),
                    "no checkpoint may be visible after a failed publication");
            Assertions.assertEquals(
                    0, temporaryFiles(jobDir).length, "the temporary file must be cleaned up");
        } finally {
            FileUtils.deleteDirectory(jobDir);
        }
    }

    /**
     * A reader that enumerates the namespace while a writer publishes checkpoints must keep
     * working. The temporary file of a publication only lives in the job directory until the
     * checkpoint name is published, so an enumeration that reads the attributes of every entry can
     * observe a file that is already gone and fail the whole call, which loses the checkpoints that
     * are really there.
     *
     * <p>Both workers terminate: the reader loop has a deadline, and the writer is gated on the
     * first enumeration so the loop cannot end without a single read.
     */
    @Test
    public void testReaderSurvivesConcurrentPublications() throws Exception {
        String jobId = "concurrent-publication-" + System.nanoTime();
        LocalFileStorage storage = new LocalFileStorage(null);
        File jobDir = new File(storage.getStorageParentDirectory() + jobId);
        FileUtils.forceMkdir(jobDir);
        int publications = 300;
        CountDownLatch readerEnumerated = new CountDownLatch(1);
        AtomicBoolean writerDone = new AtomicBoolean(false);
        AtomicReference<Throwable> writerFailure = new AtomicReference<>();
        Thread writer =
                new Thread(
                        () -> {
                            try {
                                Assertions.assertTrue(
                                        readerEnumerated.await(30, TimeUnit.SECONDS),
                                        "the reader must enumerate before the first publication");
                                for (int checkpointId = 1;
                                        checkpointId <= publications;
                                        checkpointId++) {
                                    storage.storeCheckPoint(
                                            PipelineState.builder()
                                                    .jobId(jobId)
                                                    .pipelineId(1)
                                                    .checkpointId(checkpointId)
                                                    .states(new byte[0])
                                                    .build());
                                }
                            } catch (Throwable t) {
                                writerFailure.set(t);
                            } finally {
                                writerDone.set(true);
                            }
                        },
                        "concurrent-publication-writer");
        writer.setDaemon(true);
        writer.start();
        try {
            int reads = 0;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            do {
                storage.getAllCheckpoints(jobId);
                storage.getLatestCheckpoint(jobId);
                reads++;
                readerEnumerated.countDown();
            } while (!writerDone.get() && System.nanoTime() < deadline);
            writer.join(TimeUnit.SECONDS.toMillis(30));
            Assertions.assertFalse(writer.isAlive(), "the writer must terminate");
            Assertions.assertTrue(
                    reads > 0, "the reader must have enumerated while the writer ran");
            if (writerFailure.get() != null) {
                throw new AssertionError("the writer failed", writerFailure.get());
            }
            Assertions.assertFalse(
                    storage.getAllCheckpoints(jobId).isEmpty(),
                    "the published checkpoints must stay readable");
        } finally {
            // Release the writer's gate and mark completion so a parked writer cannot wait
            // forever, then terminate the writer before deleting storage: an observation
            // failure must not race its own directory cleanup with a live writer.
            readerEnumerated.countDown();
            writerDone.set(true);
            writer.interrupt();
            writer.join(TimeUnit.SECONDS.toMillis(30));
            Assertions.assertFalse(writer.isAlive(), "the writer must terminate before cleanup");
            storage.deleteCheckpoint(jobId);
        }
    }

    /**
     * An entry that is listed and gone before the caller reads it must not fail the enumeration.
     * The seam drives that interleaving deterministically instead of leaving it to the scheduler
     * and the disk, and the committed checkpoints have to stay readable.
     */
    @Test
    public void testEntryRemovedAfterDiscoveryKeepsTheCommittedCheckpoints() throws Exception {
        String jobId = "vanished-entry-" + System.nanoTime();
        AtomicBoolean injected = new AtomicBoolean(false);
        AtomicLong nameTimestamp = new AtomicLong(0L);
        LocalFileStorage storage =
                new LocalFileStorage(null) {
                    @Override
                    public String getCheckPointName(PipelineState state) {
                        // The checkpoint name is ordered by its store timestamp, so the fixture
                        // controls that timestamp instead of sleeping: two writes inside the same
                        // millisecond would otherwise leave the order to the random name segment
                        // and the reader could select the previous checkpoint.
                        String name = super.getCheckPointName(state);
                        long timestamp =
                                nameTimestamp.updateAndGet(
                                        previous ->
                                                Math.max(System.currentTimeMillis(), previous + 1));
                        return timestamp + name.substring(name.indexOf(FILE_NAME_SPLIT));
                    }

                    @Override
                    File[] listDirectoryEntries(File directory) throws IOException {
                        File[] entries = super.listDirectoryEntries(directory);
                        if (!injected.compareAndSet(false, true)) {
                            return entries;
                        }
                        // A checkpoint of another pipeline that a retention cycle removes right
                        // after the directory was read.
                        File vanished =
                                new File(
                                        directory,
                                        System.currentTimeMillis()
                                                + "-1-2-99."
                                                + LocalFileStorage.FILE_FORMAT);
                        FileUtils.touch(vanished);
                        FileUtils.forceDelete(vanished);
                        File[] withVanished = Arrays.copyOf(entries, entries.length + 1);
                        withVanished[entries.length] = vanished;
                        return withVanished;
                    }
                };
        File jobDir = new File(storage.getStorageParentDirectory() + jobId);
        FileUtils.forceMkdir(jobDir);
        try {
            for (int checkpointId = 1; checkpointId <= 2; checkpointId++) {
                storage.storeCheckPoint(
                        PipelineState.builder()
                                .jobId(jobId)
                                .pipelineId(1)
                                .checkpointId(checkpointId)
                                .states(new byte[0])
                                .build());
            }

            Assertions.assertEquals(
                    2,
                    storage.getAllCheckpoints(jobId).size(),
                    "an entry that disappeared after it was listed must not lose the committed"
                            + " checkpoints");
            Assertions.assertTrue(injected.get(), "the controlled removal must have been driven");
            Assertions.assertEquals(
                    1,
                    storage.getLatestCheckpoint(jobId).size(),
                    "the latest checkpoint of the committed pipeline must stay readable");
            Assertions.assertEquals(
                    2,
                    storage.getLatestCheckpointByJobIdAndPipelineId(jobId, "1").getCheckpointId(),
                    "the newest committed checkpoint must stay readable");
        } finally {
            storage.deleteCheckpoint(jobId);
        }
    }

    /**
     * A namespace that exists but cannot be enumerated must fail instead of reading as an empty
     * history: a restore must not silently fall back to another source or start without the stored
     * state, and a retention cycle must not report a deletion of checkpoints it never saw.
     */
    @Test
    public void testUnreadableNamespaceIsNotAnEmptyHistory() throws Exception {
        String jobId = "unreadable-namespace-" + System.nanoTime();
        LocalFileStorage storage = new LocalFileStorage(null);
        File jobDir = new File(storage.getStorageParentDirectory() + jobId);
        FileUtils.forceMkdir(jobDir);
        try {
            for (int checkpointId = 1; checkpointId <= 2; checkpointId++) {
                storage.storeCheckPoint(
                        PipelineState.builder()
                                .jobId(jobId)
                                .pipelineId(1)
                                .checkpointId(checkpointId)
                                .states(new byte[0])
                                .build());
            }

            // Probe that this environment really refuses to enumerate a directory; a privileged
            // user would make the failure impossible to produce.
            Assertions.assertTrue(jobDir.setReadable(false, false));
            boolean listingRefused;
            try {
                listingRefused = jobDir.list() == null;
            } finally {
                jobDir.setReadable(true, false);
            }
            Assumptions.assumeTrue(
                    listingRefused, "this environment cannot produce a real listing failure");

            Assertions.assertTrue(jobDir.setReadable(false, false));
            Assertions.assertThrows(
                    CheckpointStorageException.class, () -> storage.getAllCheckpoints(jobId));
            Assertions.assertThrows(
                    CheckpointStorageException.class, () -> storage.getLatestCheckpoint(jobId));
            Assertions.assertThrows(
                    CheckpointStorageException.class,
                    () -> storage.getLatestCheckpointByJobIdAndPipelineId(jobId, "1"));
            Assertions.assertThrows(
                    CheckpointStorageException.class,
                    () -> storage.getCheckpointsByJobIdAndPipelineId(jobId, "1"));
            // The retention ledger may only drop the ids of a deletion that really happened.
            Assertions.assertThrows(
                    CheckpointStorageException.class,
                    () -> storage.deleteCheckpoint(jobId, "1", Arrays.asList("1", "2")));

            Assertions.assertTrue(jobDir.setReadable(true, false));
            Assertions.assertEquals(
                    2,
                    storage.getCheckpointsByJobIdAndPipelineId(jobId, "1").size(),
                    "a failed enumeration must neither delete nor hide the checkpoints");
        } finally {
            jobDir.setReadable(true, false);
            storage.deleteCheckpoint(jobId);
        }
    }

    /** A namespace that does not exist holds no checkpoint and still reads as an empty history. */
    @Test
    public void testMissingNamespaceStillReadsAsAnEmptyHistory() throws Exception {
        String jobId = "missing-namespace-" + System.nanoTime();
        LocalFileStorage storage = new LocalFileStorage(null);
        Assertions.assertFalse(new File(storage.getStorageParentDirectory() + jobId).exists());

        Assertions.assertTrue(storage.getAllCheckpoints(jobId).isEmpty());
        Assertions.assertTrue(storage.getLatestCheckpoint(jobId).isEmpty());
        Assertions.assertNull(storage.getLatestCheckpointByJobIdAndPipelineId(jobId, "1"));
        Assertions.assertTrue(storage.getCheckpointsByJobIdAndPipelineId(jobId, "1").isEmpty());
        // A retention retry whose files are already gone must stay idempotent.
        storage.deleteCheckpoint(jobId, "1", Collections.singletonList("1"));
    }

    @AfterAll
    public static void teardown() {
        STORAGE.deleteCheckpoint(JOB_ID);
    }
}
