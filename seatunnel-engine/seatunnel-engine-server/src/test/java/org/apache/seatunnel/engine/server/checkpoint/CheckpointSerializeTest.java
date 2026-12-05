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
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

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

    /**
     * Pins the persisted class shape that {@link ProtoStuffSerializer} records on disk.
     *
     * <p>The serializer models a type by its field names and declaration order, so renaming or
     * reordering a field silently changes the checkpoint file format that both control planes
     * share. The gate turns that into a test failure instead of relying on a golden sample from an
     * older release.
     */
    @Test
    public void persistedCheckpointClassShapeIsStable() {
        assertClassShape(
                CompletedCheckpoint.class,
                "org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint",
                "jobId",
                "pipelineId",
                "checkpointId",
                "triggerTimestamp",
                "checkpointType",
                "completedTimestamp",
                "taskStates",
                "taskStatistics",
                "isRestored");
        assertClassShape(
                ActionState.class,
                "org.apache.seatunnel.engine.server.checkpoint.ActionState",
                "stateKey",
                "subtaskStates",
                "coordinatorState",
                "parallelism");
        assertClassShape(
                ActionSubtaskState.class,
                "org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState",
                "stateKey",
                "index",
                "state");
        assertClassShape(
                ActionStateKey.class,
                "org.apache.seatunnel.engine.server.checkpoint.ActionStateKey",
                "name");
        assertClassShape(
                TaskStatistics.class,
                "org.apache.seatunnel.engine.server.checkpoint.TaskStatistics",
                "jobVertexId",
                "subtaskStats",
                "subtaskCompleted",
                "numAcknowledgedSubtasks",
                "latestAckedSubtaskStatistics");
        assertClassShape(
                SubtaskStatistics.class,
                "org.apache.seatunnel.engine.server.checkpoint.SubtaskStatistics",
                "subtaskIndex",
                "ackTimestamp",
                "stateSize",
                "subtaskStatus");
        assertClassShape(
                PipelineState.class,
                "org.apache.seatunnel.engine.checkpoint.storage.PipelineState",
                "jobId",
                "pipelineId",
                "checkpointId",
                "states");
        assertClassShape(
                CheckpointType.class,
                "org.apache.seatunnel.engine.core.checkpoint.CheckpointType",
                "auto",
                "name");
        Assertions.assertArrayEquals(
                new CheckpointType[] {
                    CheckpointType.CHECKPOINT_TYPE,
                    CheckpointType.SCHEMA_CHANGE_BEFORE_POINT_TYPE,
                    CheckpointType.SCHEMA_CHANGE_AFTER_POINT_TYPE,
                    CheckpointType.SAVEPOINT_TYPE,
                    CheckpointType.COMPLETED_POINT_TYPE
                },
                CheckpointType.values());
    }

    private static void assertClassShape(
            Class<?> type, String expectedName, String... expectedFields) {
        Assertions.assertEquals(expectedName, type.getName());
        List<String> actualFields =
                Arrays.stream(type.getDeclaredFields())
                        .filter(field -> !Modifier.isStatic(field.getModifiers()))
                        .filter(field -> !field.isSynthetic())
                        .map(Field::getName)
                        .collect(Collectors.toList());
        Assertions.assertEquals(
                Arrays.asList(expectedFields), actualFields, type.getName() + " field shape");
    }
}
