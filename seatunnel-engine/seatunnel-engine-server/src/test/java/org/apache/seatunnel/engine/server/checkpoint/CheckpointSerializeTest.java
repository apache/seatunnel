/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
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

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.fake.state.FakeSourceState;
import org.apache.seatunnel.connectors.seatunnel.file.sink.commit.FileAggregatedCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.file.sink.state.FileSinkState;
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CorruptCheckpointException;
import org.apache.seatunnel.engine.checkpoint.storage.localfile.LocalFileStorage;
import org.apache.seatunnel.engine.checkpoint.storage.state.ChunkDescriptor;
import org.apache.seatunnel.engine.checkpoint.storage.state.FileChunkStateHandle;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Tests that a completed checkpoint round-trips through the serialization layers used by checkpoint
 * storage - ProtoStuff for the {@link PipelineState} envelope and the {@link CompletedCheckpoint}
 * nested in it, and the JDK serialization wrapped by {@link DefaultSerializer} for the connector
 * state bytes nested in {@link ActionSubtaskState} - without losing information.
 *
 * <p>The round trip is exercised for {@link CheckpointType#CHECKPOINT_TYPE} and {@link
 * CheckpointType#SAVEPOINT_TYPE} - the automatic periodic checkpoint and the user-triggered
 * savepoint - as two examples of the types that checkpoint storage persists: {@code
 * CheckpointCoordinator#completePendingCheckpoint} stores every checkpoint whose type satisfies
 * {@link CheckpointType#notCompletedCheckpoint()}, which excludes only {@link
 * CheckpointType#COMPLETED_POINT_TYPE}.
 */
public class CheckpointSerializeTest {

    @TempDir private Path snapshotDir;

    /**
     * A v1 checkpoint file ({@code PipelineState} serialized with ProtoStuff) written by the code
     * base before STIP-45 from {@link #buildV1FixtureCheckpoint()}, Base64 encoded. The bytes are
     * kept in the source rather than as a binary resource, because repository checks read every
     * file as UTF-8 text.
     */
    private static final String V1_FIXTURE_BASE64 =
            "CgMxMDAQARgHIsgCCGQQARgHIIDQlf+8MSgAMOjXlf+8MTsLCwofQWN0aW9uU3RhdGVLZXkg"
                    + "LSBmaXh0dXJlLXNvdXJjZQwTCwofQWN0aW9uU3RhdGVLZXkgLSBmaXh0dXJlLXNvdXJjZQwT"
                    + "CwsKH0FjdGlvblN0YXRlS2V5IC0gZml4dHVyZS1zb3VyY2UMEAAbCghzcGxpdC0wYQoIc3Bs"
                    + "aXQtMGIcDAsLCh9BY3Rpb25TdGF0ZUtleSAtIGZpeHR1cmUtc291cmNlDBABGwoHc3BsaXQt"
                    + "MRABHAwLCwofQWN0aW9uU3RhdGVLZXkgLSBmaXh0dXJlLXNvdXJjZQwQAhscDBQbCwofQWN0"
                    + "aW9uU3RhdGVLZXkgLSBmaXh0dXJlLXNvdXJjZQwQ////////////ARsKEGVudW1lcmF0b3It"
                    + "c3RhdGUcHCADFAw8Q0RIAA==";

    /**
     * The fixture is a v1 checkpoint file written by the code base before STIP-45. It must stay
     * restorable, and serializing the same (inline) checkpoint today must yield the very same
     * bytes, i.e. the v1 on-disk format is unchanged.
     */
    @Test
    public void testV1CheckpointIsRestorableAndByteIdentical() throws IOException {
        byte[] fixture = Base64.getDecoder().decode(V1_FIXTURE_BASE64);
        ProtoStuffSerializer serializer = new ProtoStuffSerializer();

        PipelineState pipelineState = serializer.deserialize(fixture, PipelineState.class);
        CompletedCheckpoint restored =
                serializer.deserialize(pipelineState.getStates(), CompletedCheckpoint.class);

        Assertions.assertEquals(7L, restored.getCheckpointId());
        ActionState actionState =
                restored.getTaskStates().get(new ActionStateKey("ActionStateKey - fixture-source"));
        Assertions.assertTrue(actionState.getCoordinatorState().isInline());
        Assertions.assertArrayEquals(
                bytes("enumerator-state"), actionState.getCoordinatorState().getState().get(0));
        ActionSubtaskState subtask0 = actionState.getSubtaskStates().get(0);
        Assertions.assertTrue(subtask0.isInline());
        Assertions.assertNull(subtask0.getExternalStateHandle());
        Assertions.assertArrayEquals(bytes("split-0b"), subtask0.getState().get(1));
        Assertions.assertEquals(16, subtask0.getStateSize());
        Assertions.assertNull(actionState.getSubtaskStates().get(1).getState().get(1));
        Assertions.assertTrue(actionState.getSubtaskStates().get(2).getState().isEmpty());

        PipelineState reserialized =
                PipelineState.builder()
                        .jobId("100")
                        .pipelineId(1)
                        .checkpointId(7L)
                        .states(serializer.serialize(buildV1FixtureCheckpoint()))
                        .build();
        Assertions.assertArrayEquals(fixture, serializer.serialize(reserialized));
    }

    @Test
    public void testExternalStateHandleSurvivesCheckpointAndAckSerialization() throws Exception {
        ActionStateKey key = new ActionStateKey("ActionStateKey - external");
        FileChunkStateHandle handle =
                new FileChunkStateHandle(
                        "100/1/chk-8/subtask-0011223344556677-0-"
                                + "0123456789abcdef0123456789abcdef.chunk",
                        4096,
                        4120,
                        12345L);
        ActionSubtaskState external = ActionSubtaskState.ofExternal(key, 0, handle);
        ActionState actionState = new ActionState(key, 1);
        actionState.reportState(0, external);
        Map<ActionStateKey, ActionState> taskStates = new HashMap<>();
        taskStates.put(key, actionState);
        CompletedCheckpoint checkpoint =
                new CompletedCheckpoint(
                        100L,
                        1,
                        8L,
                        1L,
                        CheckpointType.CHECKPOINT_TYPE,
                        2L,
                        taskStates,
                        new HashMap<>());

        // the handle lies in the directory of its own checkpoint
        CheckpointCoordinator.checkExternalStateLocations(checkpoint);

        // _metadata payload path: ProtoStuff
        ProtoStuffSerializer serializer = new ProtoStuffSerializer();
        ActionSubtaskState fromMetadata =
                serializer
                        .deserialize(serializer.serialize(checkpoint), CompletedCheckpoint.class)
                        .getTaskStates()
                        .get(key)
                        .getSubtaskStates()
                        .get(0);
        Assertions.assertFalse(fromMetadata.isInline());
        Assertions.assertNull(fromMetadata.getState());
        Assertions.assertEquals(handle, fromMetadata.getExternalStateHandle());
        Assertions.assertEquals(4096, fromMetadata.getStateSize());

        // acknowledgement path: Java serialization of the state list
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(new ArrayList<>(Arrays.asList(external)));
        }
        try (ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            @SuppressWarnings("unchecked")
            List<ActionSubtaskState> acked = (List<ActionSubtaskState>) in.readObject();
            Assertions.assertEquals(external, acked.get(0));
        }
    }

    /** A restored checkpoint must not reference chunks of another job, pipeline or checkpoint. */
    @Test
    public void testRestoredExternalStateOutsideItsCheckpointIsRejected() {
        String attempt = "-0-0123456789abcdef0123456789abcdef.chunk";
        for (String location :
                Arrays.asList(
                        "100/1/chk-7/subtask-0011223344556677" + attempt,
                        "100/2/chk-8/subtask-0011223344556677" + attempt,
                        "200/1/chk-8/subtask-0011223344556677" + attempt,
                        "100/1/chk-8/../chk-7/subtask-0011223344556677" + attempt)) {
            ActionStateKey key = new ActionStateKey("ActionStateKey - foreign");
            ActionState actionState = new ActionState(key, 1);
            actionState.reportState(
                    0,
                    ActionSubtaskState.ofExternal(
                            key, 0, new FileChunkStateHandle(location, 1, 9, 0)));
            Map<ActionStateKey, ActionState> taskStates = new HashMap<>();
            taskStates.put(key, actionState);
            CompletedCheckpoint checkpoint =
                    new CompletedCheckpoint(
                            100L,
                            1,
                            8L,
                            1L,
                            CheckpointType.CHECKPOINT_TYPE,
                            2L,
                            taskStates,
                            new HashMap<>());
            Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () -> CheckpointCoordinator.checkExternalStateLocations(checkpoint),
                    location);
        }
    }

    @Test
    public void testToInlineReadsExternalStateFromChunk(@TempDir Path namespace) throws Exception {
        Map<String, String> config = new HashMap<>();
        config.put("namespace", namespace.toString());
        LocalFileStorage storage = new LocalFileStorage(config);
        ActionStateKey key = new ActionStateKey("ActionStateKey - enumerator");
        FileChunkStateHandle handle =
                storage.writeChunk(
                        new ChunkDescriptor("100", "1", 9, key.getName(), -1),
                        Arrays.asList(bytes("assigned-splits"), null));

        ActionSubtaskState resolved =
                ActionSubtaskState.ofExternal(key, -1, handle).toInline(() -> storage);

        Assertions.assertTrue(resolved.isInline());
        Assertions.assertEquals(-1, resolved.getIndex());
        Assertions.assertArrayEquals(bytes("assigned-splits"), resolved.getState().get(0));
        Assertions.assertNull(resolved.getState().get(1));

        ActionSubtaskState inline =
                new ActionSubtaskState(key, 0, Collections.singletonList(bytes("x")));
        Assertions.assertSame(
                inline,
                inline.toInline(
                        () -> {
                            throw new AssertionError("inline state must not touch the storage");
                        }));
    }

    /**
     * The worker restore boundary: a chunk that changed after its checkpoint was selected fails the
     * task's restore with a corrupt-content error, and a missing chunk with a read error. Neither
     * returns state, and no other checkpoint is selected for the task (the reader never falls
     * back).
     */
    @Test
    public void testToInlineFailsOnCorruptOrMissingChunk(@TempDir Path namespace) throws Exception {
        Map<String, String> config = new HashMap<>();
        config.put("namespace", namespace.toString());
        LocalFileStorage storage = new LocalFileStorage(config);
        ActionStateKey key = new ActionStateKey("ActionStateKey - source");
        FileChunkStateHandle handle =
                storage.writeChunk(
                        new ChunkDescriptor("100", "1", 9, key.getName(), 0),
                        Collections.singletonList(bytes("split-0")));
        ActionSubtaskState external = ActionSubtaskState.ofExternal(key, 0, handle);
        Path chunk = namespace.resolve(handle.getLocation());

        byte[] data = Files.readAllBytes(chunk);
        data[data.length - 1] ^= 0x01;
        Files.write(chunk, data);
        CorruptCheckpointException corrupt =
                Assertions.assertThrows(
                        CorruptCheckpointException.class, () -> external.toInline(() -> storage));
        Assertions.assertTrue(corrupt.getMessage().contains(handle.getLocation()));

        Files.delete(chunk);
        CheckpointStorageException missing =
                Assertions.assertThrows(
                        CheckpointStorageException.class, () -> external.toInline(() -> storage));
        Assertions.assertFalse(missing instanceof CorruptCheckpointException);
        Assertions.assertTrue(missing.getMessage().contains(handle.getLocation()));
    }

    /**
     * Builds the deterministic checkpoint that the {@link #V1_FIXTURE_BASE64} fixture was generated
     * from (with the pre-STIP-45 code base, where subtask state was only {@code List<byte[]>}).
     */
    static CompletedCheckpoint buildV1FixtureCheckpoint() {
        ActionStateKey key = new ActionStateKey("ActionStateKey - fixture-source");
        ActionState actionState = new ActionState(key, 3);
        actionState.reportState(
                CheckpointPlan.COORDINATOR_INDEX,
                new ActionSubtaskState(
                        key,
                        CheckpointPlan.COORDINATOR_INDEX,
                        Collections.singletonList(bytes("enumerator-state"))));
        actionState.reportState(
                0,
                new ActionSubtaskState(
                        key, 0, Arrays.asList(bytes("split-0a"), bytes("split-0b"))));
        actionState.reportState(
                1, new ActionSubtaskState(key, 1, Arrays.asList(bytes("split-1"), null)));
        actionState.reportState(2, new ActionSubtaskState(key, 2, Collections.emptyList()));
        Map<ActionStateKey, ActionState> taskStates = new HashMap<>();
        taskStates.put(key, actionState);
        return new CompletedCheckpoint(
                100L,
                1,
                7L,
                1700000000000L,
                CheckpointType.CHECKPOINT_TYPE,
                1700000001000L,
                taskStates,
                new HashMap<>());
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    @ParameterizedTest
    @EnumSource(
            value = CheckpointType.class,
            names = {"CHECKPOINT_TYPE", "SAVEPOINT_TYPE"})
    public void testCheckpointStateRoundTrip(CheckpointType checkpointType) throws IOException {
        DefaultSerializer<FakeSourceState> sourceStateSerializer = new DefaultSerializer<>();
        DefaultSerializer<FakeSourceSplit> sourceSplitSerializer = new DefaultSerializer<>();
        DefaultSerializer<FileSinkState> sinkStateSerializer = new DefaultSerializer<>();
        DefaultSerializer<FileAggregatedCommitInfo> aggregatedCommitInfoSerializer =
                new DefaultSerializer<>();

        // A source with a split enumerator in the coordinator state and one split per subtask,
        // built exactly like PendingCheckpoint#acknowledgeTask records it. Both the enumerator
        // splits and the two subtask splits carry distinct remaining row counts, and those counts
        // are asserted explicitly below because FakeSourceSplit equality ignores rowNum while the
        // reader uses rowNum to decide how many rows are still to be emitted.
        ActionStateKey sourceKey = new ActionStateKey("ActionStateKey - fake-source");
        ActionState sourceState = new ActionState(sourceKey, 2);
        Set<FakeSourceSplit> assignedSplits =
                new HashSet<>(
                        Arrays.asList(
                                new FakeSourceSplit("table-1", 0, 10),
                                new FakeSourceSplit("table-2", 1, 20)));
        sourceState.reportState(
                CheckpointPlan.COORDINATOR_INDEX,
                new ActionSubtaskState(
                        sourceKey,
                        CheckpointPlan.COORDINATOR_INDEX,
                        Collections.singletonList(
                                sourceStateSerializer.serialize(
                                        new FakeSourceState(assignedSplits)))));
        for (int index = 0; index < 2; index++) {
            sourceState.reportState(
                    index,
                    new ActionSubtaskState(
                            sourceKey,
                            index,
                            Collections.singletonList(
                                    sourceSplitSerializer.serialize(
                                            new FakeSourceSplit(
                                                    "table-" + (index + 1),
                                                    index,
                                                    10 + 10 * index)))));
        }

        // A sink with the aggregated commit info in the coordinator state and one distinct
        // transaction per subtask, so that two mixed-up subtask payloads cannot both pass the
        // assertions below.
        ActionStateKey sinkKey = new ActionStateKey("ActionStateKey - file-sink");
        ActionState sinkState = new ActionState(sinkKey, 2);
        LinkedHashMap<String, List<String>> partitionDirAndValuesMap = new LinkedHashMap<>();
        partitionDirAndValuesMap.put("dt", Collections.singletonList("ok"));
        LinkedHashMap<String, LinkedHashMap<String, String>> transactionMap = new LinkedHashMap<>();
        LinkedHashMap<String, String> moves = new LinkedHashMap<>();
        moves.put("/tmp/seatunnel/uuid-1/final", "/tmp/hive/warehouse/dt=ok");
        transactionMap.put("/tmp/seatunnel/uuid-1", moves);
        FileAggregatedCommitInfo aggregatedCommitInfo =
                new FileAggregatedCommitInfo(transactionMap, partitionDirAndValuesMap);
        sinkState.reportState(
                CheckpointPlan.COORDINATOR_INDEX,
                new ActionSubtaskState(
                        sinkKey,
                        CheckpointPlan.COORDINATOR_INDEX,
                        Collections.singletonList(
                                aggregatedCommitInfoSerializer.serialize(aggregatedCommitInfo))));
        for (int index = 0; index < 2; index++) {
            LinkedHashMap<String, String> needMoveFiles = new LinkedHashMap<>();
            needMoveFiles.put(
                    "/tmp/seatunnel/uuid-" + (index + 1) + "/final", "/tmp/hive/warehouse/dt=ok");
            sinkState.reportState(
                    index,
                    new ActionSubtaskState(
                            sinkKey,
                            index,
                            Collections.singletonList(
                                    sinkStateSerializer.serialize(
                                            new FileSinkState(
                                                    "t-" + (index + 1),
                                                    "uuid-" + (index + 1),
                                                    42L,
                                                    needMoveFiles,
                                                    partitionDirAndValuesMap,
                                                    "/tmp/seatunnel/uuid-" + (index + 1))))));
        }

        Map<ActionStateKey, ActionState> taskStates = new HashMap<>();
        taskStates.put(sourceKey, sourceState);
        taskStates.put(sinkKey, sinkState);
        Map<Long, TaskStatistics> taskStatistics = new HashMap<>();
        taskStatistics.put(1L, new TaskStatistics(1L, 32));

        CompletedCheckpoint completedCheckpoint =
                new CompletedCheckpoint(
                        679984510862884865L,
                        1,
                        1676885754364L,
                        Instant.now().toEpochMilli(),
                        checkpointType,
                        Instant.now().toEpochMilli(),
                        taskStates,
                        taskStatistics);

        // Write the snapshot through the same layers checkpoint storage uses, then read it back.
        ProtoStuffSerializer serializer = new ProtoStuffSerializer();
        PipelineState pipelineState =
                PipelineState.builder()
                        .jobId(String.valueOf(679984510862884865L))
                        .pipelineId(1)
                        .checkpointId(1676885754364L)
                        .states(serializer.serialize(completedCheckpoint))
                        .build();
        Path snapshot = Files.createFile(snapshotDir.resolve("1676885754364-316-1-2.ser"));
        Files.write(snapshot, serializer.serialize(pipelineState));

        PipelineState restoredPipeline =
                serializer.deserialize(Files.readAllBytes(snapshot), PipelineState.class);
        CompletedCheckpoint restoredCheckpoint =
                serializer.deserialize(restoredPipeline.getStates(), CompletedCheckpoint.class);

        Assertions.assertEquals(String.valueOf(679984510862884865L), restoredPipeline.getJobId());
        Assertions.assertEquals(1, restoredPipeline.getPipelineId());
        Assertions.assertEquals(1676885754364L, restoredPipeline.getCheckpointId());
        Assertions.assertEquals(679984510862884865L, restoredCheckpoint.getJobId());
        Assertions.assertEquals(1, restoredCheckpoint.getPipelineId());
        Assertions.assertEquals(1676885754364L, restoredCheckpoint.getCheckpointId());
        Assertions.assertEquals(checkpointType, restoredCheckpoint.getCheckpointType());

        ActionState restoredSourceState = restoredCheckpoint.getTaskStates().get(sourceKey);
        Assertions.assertNotNull(restoredSourceState);
        Assertions.assertEquals(2, restoredSourceState.getParallelism());
        FakeSourceState restoredSourceCoordinatorState =
                sourceStateSerializer.deserialize(
                        restoredSourceState.getCoordinatorState().getState().get(0));
        Assertions.assertEquals(assignedSplits, restoredSourceCoordinatorState.getAssignedSplits());
        Map<String, Integer> restoredSplitRowNums = new HashMap<>();
        for (FakeSourceSplit split : restoredSourceCoordinatorState.getAssignedSplits()) {
            restoredSplitRowNums.put(split.splitId(), split.getRowNum());
        }
        Assertions.assertEquals(10, restoredSplitRowNums.get("table-1_0"));
        Assertions.assertEquals(20, restoredSplitRowNums.get("table-2_1"));
        for (int index = 0; index < 2; index++) {
            FakeSourceSplit restoredSplit =
                    sourceSplitSerializer.deserialize(
                            restoredSourceState.getSubtaskStates().get(index).getState().get(0));
            Assertions.assertEquals("table-" + (index + 1) + "_" + index, restoredSplit.splitId());
            Assertions.assertEquals(10 + 10 * index, restoredSplit.getRowNum());
        }

        ActionState restoredSinkState = restoredCheckpoint.getTaskStates().get(sinkKey);
        Assertions.assertNotNull(restoredSinkState);
        FileAggregatedCommitInfo restoredAggregatedCommitInfo =
                aggregatedCommitInfoSerializer.deserialize(
                        restoredSinkState.getCoordinatorState().getState().get(0));
        Assertions.assertEquals(transactionMap, restoredAggregatedCommitInfo.getTransactionMap());
        Assertions.assertEquals(
                partitionDirAndValuesMap,
                restoredAggregatedCommitInfo.getPartitionDirAndValuesMap());
        for (int index = 0; index < 2; index++) {
            FileSinkState restoredSinkSubtaskState =
                    sinkStateSerializer.deserialize(
                            restoredSinkState.getSubtaskStates().get(index).getState().get(0));
            Assertions.assertEquals(
                    "t-" + (index + 1), restoredSinkSubtaskState.getTransactionId());
            Assertions.assertEquals(
                    "uuid-" + (index + 1), restoredSinkSubtaskState.getUuidPrefix());
            Assertions.assertEquals(42L, restoredSinkSubtaskState.getCheckpointId());
            LinkedHashMap<String, String> expectedNeedMoveFiles = new LinkedHashMap<>();
            expectedNeedMoveFiles.put(
                    "/tmp/seatunnel/uuid-" + (index + 1) + "/final", "/tmp/hive/warehouse/dt=ok");
            Assertions.assertEquals(
                    expectedNeedMoveFiles, restoredSinkSubtaskState.getNeedMoveFiles());
            Assertions.assertEquals(
                    partitionDirAndValuesMap,
                    restoredSinkSubtaskState.getPartitionDirAndValuesMap());
            Assertions.assertEquals(
                    "/tmp/seatunnel/uuid-" + (index + 1),
                    restoredSinkSubtaskState.getTransactionDir());
        }
    }
}
