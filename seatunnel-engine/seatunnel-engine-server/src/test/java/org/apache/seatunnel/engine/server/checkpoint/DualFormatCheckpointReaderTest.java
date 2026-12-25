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

package org.apache.seatunnel.engine.server.checkpoint;

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.AbstractCheckpointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.api.AbstractChunkSupportStorage;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.api.ChunkSupportStorage;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CorruptCheckpointException;
import org.apache.seatunnel.engine.checkpoint.storage.hdfs.HdfsStorage;
import org.apache.seatunnel.engine.checkpoint.storage.localfile.LocalFileStorage;
import org.apache.seatunnel.engine.checkpoint.storage.state.CheckpointFileLayout;
import org.apache.seatunnel.engine.checkpoint.storage.state.ChunkDescriptor;
import org.apache.seatunnel.engine.checkpoint.storage.state.MetadataEnvelope;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mockito;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Restore-time selection between v1 blobs and v2 {@code _metadata} checkpoints (STIP-45). */
public class DualFormatCheckpointReaderTest {

    private static final String JOB_ID = "100";
    private static final String PIPELINE_ID = "1";

    @TempDir Path namespace;

    private AbstractChunkSupportStorage storage;

    /**
     * Write time put in the next v1 file name. The v1 getters pick the "latest" file by this time
     * alone, so each store advances it to give test files distinct, ordered names without waiting
     * on the wall clock.
     */
    private long v1WriteTime = 1_000_000L;

    /** The two storage plugins implementing {@link ChunkSupportStorage}. */
    enum Backend {
        LOCAL_FILE,
        HADOOP_LOCAL_FS
    }

    private void use(Backend backend) throws Exception {
        Map<String, String> config = new HashMap<>();
        config.put("namespace", namespace.toString());
        if (backend == Backend.LOCAL_FILE) {
            storage =
                    new LocalFileStorage(config) {
                        @Override
                        public String getCheckPointName(PipelineState state) {
                            return v1Name(state);
                        }
                    };
        } else {
            // as LocalFileCheckPointTest: the Hadoop local file system needs winutils on Windows
            Assumptions.assumeFalse(
                    OS.WINDOWS.isCurrentOs(), "the Hadoop local file system needs winutils");
            config.put("fs.defaultFS", "file:///");
            config.put("disable.cache", "true");
            storage =
                    new HdfsStorage(config) {
                        @Override
                        public String getCheckPointName(PipelineState state) {
                            return v1Name(state);
                        }
                    };
        }
    }

    /**
     * The production v1 file name with {@link #v1WriteTime} in place of the wall clock. It is
     * stable for one store, since HdfsStorage asks for the name twice (temporary and final file).
     */
    private String v1Name(PipelineState state) {
        return v1WriteTime
                + "-0-"
                + state.getPipelineId()
                + "-"
                + state.getCheckpointId()
                + "."
                + AbstractCheckpointStorage.FILE_FORMAT;
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testNoCheckpointReturnsNull(Backend backend) throws Exception {
        use(backend);
        Assertions.assertNull(
                DualFormatCheckpointReader.getLatestCheckpoint(storage, JOB_ID, PIPELINE_ID));
        Assertions.assertTrue(
                DualFormatCheckpointReader.getCheckpoints(storage, JOB_ID, PIPELINE_ID).isEmpty());
        Assertions.assertNull(
                DualFormatCheckpointReader.getLatestCheckpointOfType(
                        storage, JOB_ID, PIPELINE_ID, RestoreMode.SAVEPOINT));
        Assertions.assertEquals(
                -1,
                DualFormatCheckpointReader.highestCommittedCheckpointId(
                        storage, JOB_ID, PIPELINE_ID));
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testV1OnlyIsRestoredAsBefore(Backend backend) throws Exception {
        use(backend);
        storeV1(3);

        PipelineState latest =
                DualFormatCheckpointReader.getLatestCheckpoint(storage, JOB_ID, PIPELINE_ID);

        Assertions.assertEquals(3, latest.getCheckpointId());
        Assertions.assertEquals("v1-3", text(latest));
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testNewerV2WinsAndCarriesTheSamePayloadShape(Backend backend) throws Exception {
        use(backend);
        storeV1(3);
        storeV2(4);

        PipelineState latest =
                DualFormatCheckpointReader.getLatestCheckpoint(storage, JOB_ID, PIPELINE_ID);

        Assertions.assertEquals(4, latest.getCheckpointId());
        Assertions.assertEquals(JOB_ID, latest.getJobId());
        Assertions.assertEquals(1, latest.getPipelineId());
        Assertions.assertEquals("v2-4", text(latest));
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testNewerV1WinsOverOlderV2(Backend backend) throws Exception {
        use(backend);
        storeV2(4);
        storeV1(5);

        Assertions.assertEquals(
                "v1-5",
                text(DualFormatCheckpointReader.getLatestCheckpoint(storage, JOB_ID, PIPELINE_ID)));
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testCorruptLatestMetadataFailsClosed(Backend backend) throws Exception {
        use(backend);
        storeV1(2);
        storeV2(6);
        storeV2(7);
        corruptMetadata(7);

        // the older checkpoints are valid, but restore does not fall back to them
        assertNewestCorruptFailsClosed("v2 checkpoint 7");
        Assertions.assertEquals(
                Arrays.asList("v1-2", "v2-6"),
                texts(DualFormatCheckpointReader.getCheckpoints(storage, JOB_ID, PIPELINE_ID)));
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testIncompleteV2CheckpointIsIgnored(Backend backend) throws Exception {
        use(backend);
        storeV1(2);
        // a chk dir without _metadata: the master crashed before committing it
        Files.createDirectories(
                namespace.resolve(CheckpointFileLayout.checkpointDir(JOB_ID, PIPELINE_ID, 9)));

        Assertions.assertEquals(
                "v1-2",
                text(DualFormatCheckpointReader.getLatestCheckpoint(storage, JOB_ID, PIPELINE_ID)));
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testOnlyIncompleteV2CheckpointsMeansNoCheckpoint(Backend backend) throws Exception {
        use(backend);
        // never committed: nothing to restore, which is not a failure
        Files.createDirectories(
                namespace.resolve(CheckpointFileLayout.checkpointDir(JOB_ID, PIPELINE_ID, 9)));

        Assertions.assertNull(
                DualFormatCheckpointReader.getLatestCheckpoint(storage, JOB_ID, PIPELINE_ID));
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testAllCompletedCheckpointsCorruptFailsClosed(Backend backend) throws Exception {
        use(backend);
        storeV2(6);
        storeV2(7);
        corruptMetadata(6);
        corruptMetadata(7);

        // returning null here would restart the job from its initial position
        CheckpointStorageException latestFailure =
                Assertions.assertThrows(
                        CheckpointStorageException.class,
                        () ->
                                DualFormatCheckpointReader.getLatestCheckpoint(
                                        storage, JOB_ID, PIPELINE_ID));
        Assertions.assertTrue(latestFailure.getMessage().contains("Job " + JOB_ID));
        Assertions.assertTrue(latestFailure.getMessage().contains("pipeline " + PIPELINE_ID));
        Assertions.assertTrue(latestFailure.getMessage().contains("v2 checkpoint 7"));

        CheckpointStorageException listFailure =
                Assertions.assertThrows(
                        CheckpointStorageException.class,
                        () ->
                                DualFormatCheckpointReader.getCheckpoints(
                                        storage, JOB_ID, PIPELINE_ID));
        Assertions.assertTrue(listFailure.getMessage().contains("all are corrupt"));
        Assertions.assertTrue(listFailure.getMessage().contains("v2 checkpoint 7"));
        Assertions.assertTrue(listFailure.getMessage().contains("v2 checkpoint 6"));
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testCorruptLatestV1FailsClosed(Backend backend) throws Exception {
        use(backend);
        storeV1(2);
        storeV1(3);
        corruptV1(3);

        assertNewestCorruptFailsClosed("v1 checkpoint 3");
        Assertions.assertEquals(
                Collections.singletonList("v1-2"),
                texts(DualFormatCheckpointReader.getCheckpoints(storage, JOB_ID, PIPELINE_ID)));
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testAllV1CorruptAndNoV2FailsClosed(Backend backend) throws Exception {
        use(backend);
        storeV1(3);
        corruptV1(3);

        CheckpointStorageException latestFailure =
                Assertions.assertThrows(
                        CheckpointStorageException.class,
                        () ->
                                DualFormatCheckpointReader.getLatestCheckpoint(
                                        storage, JOB_ID, PIPELINE_ID));
        Assertions.assertTrue(latestFailure.getMessage().contains("v1 checkpoint 3"));
        Assertions.assertTrue(latestFailure.getMessage().contains("Job " + JOB_ID));
        CheckpointStorageException listFailure =
                Assertions.assertThrows(
                        CheckpointStorageException.class,
                        () ->
                                DualFormatCheckpointReader.getCheckpoints(
                                        storage, JOB_ID, PIPELINE_ID));
        Assertions.assertTrue(listFailure.getMessage().contains("v1 checkpoint 3"));
    }

    /**
     * A newest v1 file that cannot be read at all (here: no read permission, an {@link
     * java.io.IOException}) must fail the restore even though an older checkpoint is readable: the
     * file itself may be intact, and restoring the older checkpoint would replay data. The v1
     * getters also swallow this failure, so the reader must not rely on them.
     */
    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testV1FileThatCannotBeReadFailsTheRestore(Backend backend) throws Exception {
        use(backend);
        storeV1(2);
        storeV1(3);
        Path file = v1File(3);
        Set<PosixFilePermission> original = makeUnreadable(file);
        try {
            // the existing v1 getters swallow the read failure: local file storage reports no
            // latest checkpoint, the Hadoop storage skips the file when listing
            if (backend == Backend.LOCAL_FILE) {
                Assertions.assertNull(
                        storage.getLatestCheckpointByJobIdAndPipelineId(JOB_ID, PIPELINE_ID));
            } else {
                Assertions.assertEquals(
                        1, storage.getCheckpointsByJobIdAndPipelineId(JOB_ID, PIPELINE_ID).size());
            }

            assertReadFailure(
                    () ->
                            DualFormatCheckpointReader.getLatestCheckpoint(
                                    storage, JOB_ID, PIPELINE_ID),
                    "v1");
            assertReadFailure(
                    () -> DualFormatCheckpointReader.getCheckpoints(storage, JOB_ID, PIPELINE_ID),
                    "v1");
            assertReadFailure(
                    () ->
                            DualFormatCheckpointReader.getLatestCheckpointOfType(
                                    storage, JOB_ID, PIPELINE_ID, RestoreMode.CHECKPOINT),
                    "v1");
        } finally {
            Files.setPosixFilePermissions(file, original);
        }
        // once readable again, the newest checkpoint is used
        Assertions.assertEquals(
                "v1-3",
                text(DualFormatCheckpointReader.getLatestCheckpoint(storage, JOB_ID, PIPELINE_ID)));
    }

    /**
     * As for v1: a v2 metadata file that cannot be read fails the restore instead of rolling back.
     */
    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testV2MetadataThatCannotBeReadFailsTheRestore(Backend backend) throws Exception {
        use(backend);
        storeV2(6);
        storeV2(7);
        Path metadata =
                namespace.resolve(CheckpointFileLayout.metadataPath(JOB_ID, PIPELINE_ID, 7));
        Set<PosixFilePermission> original = makeUnreadable(metadata);
        try {
            assertReadFailure(
                    () ->
                            DualFormatCheckpointReader.getLatestCheckpoint(
                                    storage, JOB_ID, PIPELINE_ID),
                    "metadata");
            assertReadFailure(
                    () -> DualFormatCheckpointReader.getCheckpoints(storage, JOB_ID, PIPELINE_ID),
                    "metadata");
        } finally {
            Files.setPosixFilePermissions(metadata, original);
        }
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testCorruptV1NewerThanValidV2FailsClosed(Backend backend) throws Exception {
        use(backend);
        storeV2(4);
        storeV1(5);
        corruptV1(5);

        assertNewestCorruptFailsClosed("v1 checkpoint 5");
        Assertions.assertEquals(
                Collections.singletonList("v2-4"),
                texts(DualFormatCheckpointReader.getCheckpoints(storage, JOB_ID, PIPELINE_ID)));
    }

    /**
     * A valid {@code _metadata} copied into another checkpoint's or pipeline's directory keeps a
     * valid CRC, but its payload belongs elsewhere; it is corrupt content and never restored.
     */
    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testV2MetadataOfAnotherCheckpointIsRejected(Backend backend) throws Exception {
        use(backend);
        storeV2(3);
        copyMetadata(JOB_ID, PIPELINE_ID, 3, JOB_ID, PIPELINE_ID, 9);
        storage.writeMetadata(
                JOB_ID, "2", 10, MetadataEnvelope.of(payload(JOB_ID, 2, 10, CHECKPOINT)));
        copyMetadata(JOB_ID, "2", 10, JOB_ID, PIPELINE_ID, 10);
        storage.writeMetadata(
                "200", PIPELINE_ID, 11, MetadataEnvelope.of(payload("200", 1, 11, CHECKPOINT)));
        copyMetadata("200", PIPELINE_ID, 11, JOB_ID, PIPELINE_ID, 11);
        Assertions.assertEquals(
                Arrays.asList(3L, 9L, 10L, 11L),
                storage.listCompletedCheckpointIds(JOB_ID, PIPELINE_ID));

        assertNewestCorruptFailsClosed("v2 checkpoint 11");
        Assertions.assertEquals(
                Collections.singletonList("v2-3"),
                texts(DualFormatCheckpointReader.getCheckpoints(storage, JOB_ID, PIPELINE_ID)));
    }

    /**
     * Typed restore: the type of a corrupt candidate is unknown, so it may be the requested
     * savepoint, and an older candidate may belong to a superseded run. A typed restore must not
     * silently start from scratch or from an older checkpoint.
     */
    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testTypedRestoreWithCorruptCandidatesFailsClosed(Backend backend) throws Exception {
        use(backend);
        storeV1Typed(2, SAVEPOINT);
        storeV1Typed(3, CHECKPOINT);
        storeV1Typed(4, CHECKPOINT);
        storeV1Typed(5, CHECKPOINT);
        storeV1Typed(6, SAVEPOINT);
        corruptV1(6);

        // an older valid savepoint is not used while a newer candidate is corrupt
        assertTypedFailsClosed(RestoreMode.SAVEPOINT, "v1 checkpoint 6");
        // a checkpoint restore does not fall back past the corrupt candidate either
        assertTypedFailsClosed(RestoreMode.CHECKPOINT, "v1 checkpoint 6");

        // a valid savepoint written after the corrupt candidate is used
        storeV1Typed(7, SAVEPOINT);
        Assertions.assertEquals(
                7,
                DualFormatCheckpointReader.getLatestCheckpointOfType(
                                storage, JOB_ID, PIPELINE_ID, RestoreMode.SAVEPOINT)
                        .getCheckpointId());
    }

    /** Only corrupt candidates: a typed restore fails instead of starting from scratch. */
    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testTypedRestoreWithOnlyCorruptCandidatesFailsClosed(Backend backend)
            throws Exception {
        use(backend);
        storeV1Typed(6, SAVEPOINT);
        corruptV1(6);

        assertTypedFailsClosed(RestoreMode.SAVEPOINT, "v1 checkpoint 6");
    }

    /**
     * Typed restore follows the v1 write order, not the checkpoint id: a newer run restored from an
     * older checkpoint reuses lower ids. A corrupt checkpoint written after a valid requested one
     * fails the restore even when its id is lower or equal, and the newest-written match is
     * selected over a superseded run's higher id.
     */
    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testTypedRestoreUsesWriteOrderAcrossRuns(Backend backend) throws Exception {
        use(backend);
        // superseded run: savepoint 3, then checkpoints up to 7, then savepoint 8
        storeV1Typed(3, SAVEPOINT);
        for (long id = 4; id <= 7; id++) {
            storeV1(id);
        }
        storeV1Typed(8, SAVEPOINT);
        // the current run restored savepoint 3; its newer savepoint 4 is selected over 8
        storeV1Typed(4, SAVEPOINT);
        Assertions.assertEquals(
                "v1-4",
                text(
                        DualFormatCheckpointReader.getLatestCheckpointOfType(
                                storage, JOB_ID, PIPELINE_ID, RestoreMode.SAVEPOINT)));

        // the current run then writes a corrupt checkpoint 5, lower than the superseded 7 and 8
        storeV1Raw(5, "not a checkpoint".getBytes(StandardCharsets.UTF_8));
        assertTypedFailsClosed(RestoreMode.SAVEPOINT, "v1 checkpoint 5");
        assertTypedFailsClosed(RestoreMode.CHECKPOINT, "v1 checkpoint 5");
    }

    /**
     * The order across formats: v1 files in write order, v2 checkpoints by id, and the two lists
     * merged by checkpoint id, v2 first on a tie. Write time is not compared across formats: a v1
     * file written after a v2 checkpoint with a higher id is ordered after it.
     */
    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testMixedFormatOrderMergesByCheckpointId(Backend backend) throws Exception {
        use(backend);
        storeV2Typed(4, SAVEPOINT);
        storeV1Typed(5, SAVEPOINT);
        Assertions.assertEquals("v1-5", latestSavepoint());

        // a tie on the id: v2 first
        storeV2Typed(6, SAVEPOINT);
        storeV1Typed(6, SAVEPOINT);
        Assertions.assertEquals("v2-6", latestSavepoint());
        Assertions.assertEquals(
                "v2-6",
                text(DualFormatCheckpointReader.getLatestCheckpoint(storage, JOB_ID, PIPELINE_ID)));

        // a v1 file written later with a lower id does not win over the higher v2 id
        storeV2Typed(8, SAVEPOINT);
        storeV1Typed(7, SAVEPOINT);
        Assertions.assertEquals("v2-8", latestSavepoint());
        Assertions.assertEquals(
                "v2-8",
                text(DualFormatCheckpointReader.getLatestCheckpoint(storage, JOB_ID, PIPELINE_ID)));
    }

    private String latestSavepoint() throws Exception {
        return text(
                DualFormatCheckpointReader.getLatestCheckpointOfType(
                        storage, JOB_ID, PIPELINE_ID, RestoreMode.SAVEPOINT));
    }

    private void storeV2Typed(long checkpointId, CheckpointType type) throws Exception {
        storage.writeMetadata(
                JOB_ID,
                PIPELINE_ID,
                checkpointId,
                MetadataEnvelope.of(payload(JOB_ID, 1, checkpointId, type)));
    }

    /** A newer corrupt file reusing the id of a valid older one fails a typed restore. */
    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testTypedRestoreWithCorruptReusedIdFailsClosed(Backend backend) throws Exception {
        use(backend);
        storeV1Typed(7, SAVEPOINT);
        storeV1Raw(7, "not a checkpoint".getBytes(StandardCharsets.UTF_8));

        assertTypedFailsClosed(RestoreMode.SAVEPOINT, "v1 checkpoint 7");
        assertTypedFailsClosed(RestoreMode.CHECKPOINT, "v1 checkpoint 7");
    }

    /**
     * A committed checkpoint id stays committed (create-once) even when its metadata is corrupt, so
     * a run that continues numbering in this directory from a lower restored id (e.g. a savepoint
     * of another job) must start above it.
     */
    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testNextCheckpointIdStartsAboveCorruptCommittedIds(Backend backend)
            throws Exception {
        use(backend);
        storeV2(6);
        storeV2(7);
        corruptMetadata(7);

        assertNewestCorruptFailsClosed("v2 checkpoint 7");
        long restoredCheckpointId = 6;
        long highest =
                DualFormatCheckpointReader.highestCommittedCheckpointId(
                        storage, JOB_ID, PIPELINE_ID);
        Assertions.assertEquals(7, highest);
        // restored id + 1 would be refused
        Assertions.assertThrows(
                CheckpointStorageException.class,
                () ->
                        storage.writeMetadata(
                                JOB_ID,
                                PIPELINE_ID,
                                7,
                                MetadataEnvelope.of(payload(JOB_ID, 1, 7, CHECKPOINT))));

        // the id CheckpointManager continues with is free
        long next = Math.max(restoredCheckpointId, highest) + 1;
        storage.writeChunk(
                new ChunkDescriptor(JOB_ID, PIPELINE_ID, next, "action", 0),
                Collections.singletonList("state".getBytes(StandardCharsets.UTF_8)));
        storeV2(next);
        Assertions.assertEquals(
                "v2-8",
                text(DualFormatCheckpointReader.getLatestCheckpoint(storage, JOB_ID, PIPELINE_ID)));

        // v1 ids do not count: a v1 file name is unique, so its id can be reused
        storeV1(12);
        corruptV1(12);
        Assertions.assertEquals(
                8,
                DualFormatCheckpointReader.highestCommittedCheckpointId(
                        storage, JOB_ID, PIPELINE_ID));
    }

    /**
     * The v1 restore contract: restoring the same savepoint again continues after it and reuses the
     * ids of a superseded attempt, whose files are written earlier; the newest write of the current
     * attempt is selected even though the superseded attempt has higher ids.
     */
    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testV1OnlyRestoreKeepsNumberingAfterTheRestoredCheckpoint(Backend backend)
            throws Exception {
        use(backend);
        // savepoint 3, then a superseded attempt restored from it that reached checkpoint 7
        storeV1Typed(3, SAVEPOINT);
        for (long id = 4; id <= 7; id++) {
            storeV1(id);
        }
        Assertions.assertEquals(
                -1,
                DualFormatCheckpointReader.highestCommittedCheckpointId(
                        storage, JOB_ID, PIPELINE_ID),
                "v1 ids must not move the counter above the restored checkpoint");

        // the current attempt restores savepoint 3 again and reuses id 4 for its newer state
        PipelineState savepoint =
                DualFormatCheckpointReader.getLatestCheckpointOfType(
                        storage, JOB_ID, PIPELINE_ID, RestoreMode.SAVEPOINT);
        Assertions.assertEquals(3, savepoint.getCheckpointId());
        storeV1(4);

        // a failover takes the current attempt's newest write, not the superseded id 7
        PipelineState latest =
                DualFormatCheckpointReader.getLatestCheckpoint(storage, JOB_ID, PIPELINE_ID);
        Assertions.assertEquals(4, latest.getCheckpointId());
        Assertions.assertEquals(
                storage.getLatestCheckpointByJobIdAndPipelineId(JOB_ID, PIPELINE_ID)
                        .getCheckpointId(),
                latest.getCheckpointId(),
                "the dual-format reader must select the same v1 file as the legacy getter");

        // the current run's only new checkpoint is corrupt: the superseded run's checkpoints are
        // intact and pass the identity check, but restoring one would resume the wrong execution
        storeV1Raw(5, "not a checkpoint".getBytes(StandardCharsets.UTF_8));
        assertNewestCorruptFailsClosed("v1 checkpoint 5");
    }

    /**
     * The superseded run cannot be told apart by checkpoint ids: after an aborted checkpoint the
     * current run's first file may have a higher id than every file of the run it supersedes, so
     * the candidates look like one run. Restore still never falls back past the corrupt newest one.
     */
    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testCorruptNewestAfterAbortedCheckpointDoesNotRestoreSupersededRun(Backend backend)
            throws Exception {
        use(backend);
        // superseded run: savepoint 3, then checkpoint 4
        storeV1Typed(3, SAVEPOINT);
        storeV1(4);
        // current run restored savepoint 3, its checkpoint 4 aborted, its checkpoint 5 is corrupt
        storeV1Raw(5, "not a checkpoint".getBytes(StandardCharsets.UTF_8));

        assertNewestCorruptFailsClosed("v1 checkpoint 5");
        CheckpointStorageException typed =
                Assertions.assertThrows(
                        CheckpointStorageException.class,
                        () ->
                                DualFormatCheckpointReader.getLatestCheckpointOfType(
                                        storage, JOB_ID, PIPELINE_ID, RestoreMode.CHECKPOINT));
        Assertions.assertTrue(typed.getMessage().contains("v1 checkpoint 5"), typed.getMessage());
    }

    /**
     * A v1 file whose outer {@link PipelineState} is valid but whose payload is not a checkpoint,
     * or is a truncated one, is corrupt content: it is never selected (and so never fails later in
     * the coordinator), and the restore fails closed instead of falling back.
     */
    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testV1WithInvalidInnerCheckpointIsCorrupt(Backend backend) throws Exception {
        use(backend);
        storeV1(2);
        storeV1Raw(3, "not a checkpoint".getBytes(StandardCharsets.UTF_8));
        byte[] valid = payload(JOB_ID, 1, 4, CHECKPOINT, V1_COMPLETED_TIMESTAMP);
        storeV1Raw(4, Arrays.copyOf(valid, valid.length / 2));

        assertNewestCorruptFailsClosed("v1 checkpoint 4");
        Assertions.assertEquals(
                Collections.singletonList("v1-2"),
                texts(DualFormatCheckpointReader.getCheckpoints(storage, JOB_ID, PIPELINE_ID)));
        Assertions.assertThrows(
                CheckpointStorageException.class,
                () ->
                        DualFormatCheckpointReader.getLatestCheckpointOfType(
                                storage, JOB_ID, PIPELINE_ID, RestoreMode.CHECKPOINT));
    }

    /**
     * A v1 file whose outer {@link PipelineState} matches its name but whose payload is the
     * checkpoint of another job, pipeline or checkpoint id is corrupt content, as for v2 metadata.
     */
    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testV1HoldingAnotherCheckpointIsRejected(Backend backend) throws Exception {
        use(backend);
        storeV1(2);
        storeV1Raw(3, payload("200", 1, 3, CHECKPOINT, V1_COMPLETED_TIMESTAMP));
        storeV1Raw(4, payload(JOB_ID, 2, 4, CHECKPOINT, V1_COMPLETED_TIMESTAMP));
        storeV1Raw(5, payload(JOB_ID, 1, 9, CHECKPOINT, V1_COMPLETED_TIMESTAMP));

        assertNewestCorruptFailsClosed("v1 checkpoint 5");
        Assertions.assertEquals(
                Collections.singletonList("v1-2"),
                texts(DualFormatCheckpointReader.getCheckpoints(storage, JOB_ID, PIPELINE_ID)));
    }

    /** A v1 file of another job moved into this job's directory is never restored. */
    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testV1FileOfAnotherJobIsRejected(Backend backend) throws Exception {
        use(backend);
        storeV1(2);
        // the outer state belongs to job 200; only its payload claims this job
        v1WriteTime++;
        storage.storeCheckPoint(
                PipelineState.builder()
                        .jobId("200")
                        .pipelineId(Integer.parseInt(PIPELINE_ID))
                        .checkpointId(3)
                        .states(payload(JOB_ID, 1, 3, CHECKPOINT, V1_COMPLETED_TIMESTAMP))
                        .build());
        try (Stream<Path> stream = Files.list(namespace.resolve("200"))) {
            for (Path file :
                    stream.filter(f -> f.getFileName().toString().endsWith(".ser"))
                            .collect(Collectors.toList())) {
                Files.move(file, namespace.resolve(JOB_ID).resolve(file.getFileName()));
            }
        }
        Assertions.assertEquals(2, storage.listV1Checkpoints(JOB_ID, PIPELINE_ID).size());

        assertNewestCorruptFailsClosed("v1 checkpoint 3");
        Assertions.assertEquals(
                Collections.singletonList("v1-2"),
                texts(DualFormatCheckpointReader.getCheckpoints(storage, JOB_ID, PIPELINE_ID)));
    }

    /** Only v1 candidates with invalid payloads: fail closed instead of starting from scratch. */
    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testAllV1InnerCheckpointsInvalidFailsClosed(Backend backend) throws Exception {
        use(backend);
        storeV1Raw(3, "not a checkpoint".getBytes(StandardCharsets.UTF_8));
        storeV1Raw(4, payload("200", 1, 4, CHECKPOINT, V1_COMPLETED_TIMESTAMP));

        assertNewestCorruptFailsClosed("v1 checkpoint 4");
        CheckpointStorageException listFailure =
                Assertions.assertThrows(
                        CheckpointStorageException.class,
                        () ->
                                DualFormatCheckpointReader.getCheckpoints(
                                        storage, JOB_ID, PIPELINE_ID));
        Assertions.assertTrue(listFailure.getMessage().contains("all are corrupt"));
        Assertions.assertTrue(listFailure.getMessage().contains("v1 checkpoint 3"));
        Assertions.assertTrue(listFailure.getMessage().contains("v1 checkpoint 4"));
    }

    /**
     * Typed restore classifies an invalid v1 payload as a corrupt candidate: a savepoint restore
     * refuses an older savepoint while it is newer, instead of failing on deserialization.
     */
    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testTypedRestoreTreatsInvalidV1PayloadAsCorrupt(Backend backend) throws Exception {
        use(backend);
        storeV1Typed(2, SAVEPOINT);
        storeV1Raw(3, "not a checkpoint".getBytes(StandardCharsets.UTF_8));

        assertTypedFailsClosed(RestoreMode.SAVEPOINT, "v1 checkpoint 3");

        // a valid savepoint newer than the corrupt candidate is used
        storeV1Typed(4, SAVEPOINT);
        Assertions.assertEquals(
                4,
                DualFormatCheckpointReader.getLatestCheckpointOfType(
                                storage, JOB_ID, PIPELINE_ID, RestoreMode.SAVEPOINT)
                        .getCheckpointId());
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    public void testGetCheckpointsMergesBothFormatsAndSkipsCorrupted(Backend backend)
            throws Exception {
        use(backend);
        storeV1(1);
        storeV2(2);
        storeV2(3);
        corruptMetadata(3);

        Assertions.assertEquals(
                Arrays.asList("v1-1", "v2-2"),
                texts(DualFormatCheckpointReader.getCheckpoints(storage, JOB_ID, PIPELINE_ID)));
    }

    @Test
    public void testStorageWithoutChunkSupportOnlyUsesV1() throws Exception {
        CheckpointStorage legacy = Mockito.mock(CheckpointStorage.class);
        PipelineState v1 =
                PipelineState.builder()
                        .jobId(JOB_ID)
                        .pipelineId(1)
                        .checkpointId(3)
                        .states(payload(JOB_ID, 1, 3, SAVEPOINT))
                        .build();
        Mockito.when(legacy.getLatestCheckpointByJobIdAndPipelineId(JOB_ID, PIPELINE_ID))
                .thenReturn(v1);
        Mockito.when(legacy.getCheckpointsByJobIdAndPipelineId(JOB_ID, PIPELINE_ID))
                .thenReturn(Collections.singletonList(v1));

        Assertions.assertSame(
                v1, DualFormatCheckpointReader.getLatestCheckpoint(legacy, JOB_ID, PIPELINE_ID));
        Assertions.assertEquals(
                1, DualFormatCheckpointReader.getCheckpoints(legacy, JOB_ID, PIPELINE_ID).size());
        Assertions.assertSame(
                v1,
                DualFormatCheckpointReader.getLatestCheckpointOfType(
                        legacy, JOB_ID, PIPELINE_ID, RestoreMode.SAVEPOINT));
        Assertions.assertEquals(
                -1,
                DualFormatCheckpointReader.highestCommittedCheckpointId(
                        legacy, JOB_ID, PIPELINE_ID));
    }

    private static final CheckpointType CHECKPOINT = CheckpointType.CHECKPOINT_TYPE;
    private static final CheckpointType SAVEPOINT = CheckpointType.SAVEPOINT_TYPE;

    /** Completed timestamps marking the format a test checkpoint was stored in. */
    private static final long V1_COMPLETED_TIMESTAMP = 11L;

    private static final long V2_COMPLETED_TIMESTAMP = 2L;

    private interface Read {
        Object run() throws Exception;
    }

    /**
     * Asserts that the latest-checkpoint restore fails closed because its newest candidate, named
     * in the message, is corrupt, instead of returning an older checkpoint.
     */
    private void assertNewestCorruptFailsClosed(String newestCandidate) {
        CheckpointStorageException failure =
                Assertions.assertThrows(
                        CheckpointStorageException.class,
                        () ->
                                DualFormatCheckpointReader.getLatestCheckpoint(
                                        storage, JOB_ID, PIPELINE_ID));
        Assertions.assertFalse(failure instanceof CorruptCheckpointException, failure.toString());
        Assertions.assertTrue(
                failure.getMessage().contains("the newest checkpoint is corrupt"),
                failure.getMessage());
        Assertions.assertTrue(failure.getMessage().contains("Job " + JOB_ID), failure.getMessage());
        Assertions.assertTrue(failure.getMessage().contains(newestCandidate), failure.getMessage());
    }

    /** Asserts that a typed restore fails closed on the named corrupt candidate. */
    private void assertTypedFailsClosed(RestoreMode restoreMode, String corruptCandidate) {
        CheckpointStorageException failure =
                Assertions.assertThrows(
                        CheckpointStorageException.class,
                        () ->
                                DualFormatCheckpointReader.getLatestCheckpointOfType(
                                        storage, JOB_ID, PIPELINE_ID, restoreMode));
        Assertions.assertFalse(failure instanceof CorruptCheckpointException, failure.toString());
        Assertions.assertTrue(
                failure.getMessage().contains("refusing to restore an older one"),
                failure.getMessage());
        Assertions.assertTrue(
                failure.getMessage().contains(corruptCandidate), failure.getMessage());
    }

    /** Asserts a read failure: not a corrupt-content failure, and no fallback was returned. */
    private static void assertReadFailure(Read read, String expectedMessagePart) {
        CheckpointStorageException failure =
                Assertions.assertThrows(CheckpointStorageException.class, read::run);
        Assertions.assertFalse(failure instanceof CorruptCheckpointException, failure.toString());
        Assertions.assertTrue(
                failure.getMessage().contains(expectedMessagePart), failure.getMessage());
    }

    /**
     * Removes all permissions of a file; skips the test where POSIX permissions are not supported
     * (e.g. Windows) or not enforced (privileged users). Returns the original permissions.
     */
    private static Set<PosixFilePermission> makeUnreadable(Path file) throws Exception {
        // checked before any POSIX call: e.g. the Windows default file system has no POSIX view
        Assumptions.assumeTrue(
                Files.getFileStore(file).supportsFileAttributeView(PosixFileAttributeView.class),
                "the file system does not support POSIX permissions");
        Set<PosixFilePermission> original = Files.getPosixFilePermissions(file);
        Files.setPosixFilePermissions(file, Collections.emptySet());
        if (Files.isReadable(file)) {
            Files.setPosixFilePermissions(file, original);
            Assumptions.abort("file permissions are not enforced");
        }
        return original;
    }

    /**
     * Stores a v1 checkpoint holding a real serialized {@link CompletedCheckpoint}, as in
     * production.
     */
    private void storeV1(long checkpointId) throws Exception {
        storeV1Typed(checkpointId, CHECKPOINT);
    }

    private void storeV1Typed(long checkpointId, CheckpointType type) throws Exception {
        storeV1Raw(checkpointId, payload(JOB_ID, 1, checkpointId, type, V1_COMPLETED_TIMESTAMP));
    }

    /**
     * Stores a v1 checkpoint file. Its name carries the write time, and the existing v1 getters
     * pick the "latest" file by that time alone, keeping whichever file the directory listing
     * returns first on a tie. Each call uses a later {@link #v1WriteTime}, so files stored later
     * are deterministically newer.
     */
    private void storeV1Raw(long checkpointId, byte[] states) throws Exception {
        v1WriteTime++;
        storage.storeCheckPoint(
                PipelineState.builder()
                        .jobId(JOB_ID)
                        .pipelineId(Integer.parseInt(PIPELINE_ID))
                        .checkpointId(checkpointId)
                        .states(states)
                        .build());
    }

    /** Commits a v2 checkpoint whose payload is a real serialized {@link CompletedCheckpoint}. */
    private void storeV2(long checkpointId) throws Exception {
        storage.writeMetadata(
                JOB_ID,
                PIPELINE_ID,
                checkpointId,
                MetadataEnvelope.of(payload(JOB_ID, 1, checkpointId, CHECKPOINT)));
    }

    private static byte[] payload(
            String jobId, int pipelineId, long checkpointId, CheckpointType type) {
        return payload(jobId, pipelineId, checkpointId, type, V2_COMPLETED_TIMESTAMP);
    }

    /**
     * A serialized {@link CompletedCheckpoint}; its completed timestamp tells which format the test
     * stored it in, see {@link #text}.
     */
    private static byte[] payload(
            String jobId,
            int pipelineId,
            long checkpointId,
            CheckpointType type,
            long completedTimestamp) {
        return new ProtoStuffSerializer()
                .serialize(
                        new CompletedCheckpoint(
                                Long.parseLong(jobId),
                                pipelineId,
                                checkpointId,
                                1L,
                                type,
                                completedTimestamp,
                                new HashMap<>(),
                                new HashMap<>()));
    }

    private void copyMetadata(
            String fromJob,
            String fromPipeline,
            long fromId,
            String toJob,
            String toPipeline,
            long toId)
            throws Exception {
        Path target = namespace.resolve(CheckpointFileLayout.metadataPath(toJob, toPipeline, toId));
        Files.createDirectories(target.getParent());
        Files.copy(
                namespace.resolve(CheckpointFileLayout.metadataPath(fromJob, fromPipeline, fromId)),
                target);
    }

    /** Flips the last byte of a committed {@code _metadata}, so its CRC check fails. */
    private void corruptMetadata(long checkpointId) throws Exception {
        Path metadata =
                namespace.resolve(
                        CheckpointFileLayout.metadataPath(JOB_ID, PIPELINE_ID, checkpointId));
        byte[] bytes = Files.readAllBytes(metadata);
        bytes[bytes.length - 1] ^= 0x01;
        writeContent(metadata, bytes);
    }

    /** Overwrites the v1 file of a checkpoint with bytes that are not a checkpoint. */
    private void corruptV1(long checkpointId) throws Exception {
        writeContent(v1File(checkpointId), "not a checkpoint".getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Replaces a file's content as a faulty writer would. The Hadoop local file system keeps a
     * {@code .<name>.crc} side file and would report a changed file as an I/O error ({@code
     * ChecksumException}); it is removed so the corrupt content itself is read and validated.
     */
    private static void writeContent(Path file, byte[] content) throws Exception {
        Files.write(file, content);
        Files.deleteIfExists(file.resolveSibling("." + file.getFileName() + ".crc"));
    }

    private Path v1File(long checkpointId) throws Exception {
        String suffix = "-" + PIPELINE_ID + "-" + checkpointId + ".ser";
        List<Path> files;
        try (Stream<Path> stream = Files.list(namespace.resolve(JOB_ID))) {
            files =
                    stream.filter(f -> f.getFileName().toString().endsWith(suffix))
                            .collect(Collectors.toList());
        }
        Assertions.assertEquals(1, files.size(), "v1 file of checkpoint " + checkpointId);
        return files.get(0);
    }

    private static List<String> texts(List<PipelineState> states) {
        return states.stream()
                .map(DualFormatCheckpointReaderTest::text)
                .sorted()
                .collect(Collectors.toList());
    }

    /**
     * Labels a restored state as {@code v1-<id>} or {@code v2-<id>}. Both formats hold a serialized
     * {@link CompletedCheckpoint}; the format it was stored in is marked by its completed
     * timestamp.
     */
    private static String text(PipelineState state) {
        CompletedCheckpoint checkpoint =
                new ProtoStuffSerializer()
                        .deserialize(state.getStates(), CompletedCheckpoint.class);
        String format =
                checkpoint.getCompletedTimestamp() == V1_COMPLETED_TIMESTAMP ? "v1-" : "v2-";
        return format + checkpoint.getCheckpointId();
    }
}
