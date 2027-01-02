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

package org.apache.seatunnel.engine.server.task.source;

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.source.managed.ManagedSourceReader;
import org.apache.seatunnel.api.source.managed.PollStatus;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ManagedSourceRuntimeConfig;
import org.apache.seatunnel.engine.common.runtime.source.ManagedSourceRuntimeMode;
import org.apache.seatunnel.engine.common.runtime.source.ManagedSourceRuntimeSelection;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.AbstractTask;
import org.apache.seatunnel.engine.server.task.Progress;
import org.apache.seatunnel.engine.server.task.SeaTunnelSourceCollector;
import org.apache.seatunnel.engine.server.task.SeaTunnelTask;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.task.flow.SourceFlowLifeCycle;
import org.apache.seatunnel.engine.server.task.operation.source.ManagedCoordinatorCommandOperation;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

class ManagedSourceCheckpointStateTest {

    @Test
    void softClockSamplingNeverSkipsRecordOrByteLimits() {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        ManagedPollContext records = new ManagedPollContext(2, 100, deadline);
        ManagedPollContext bytes = new ManagedPollContext(100, 2, deadline);
        for (ManagedPollContext context : Arrays.asList(records, bytes)) {
            Assertions.assertFalse(context.shouldYield());
            context.recordEmitted(1);
            Assertions.assertFalse(context.shouldYield());
            context.recordEmitted(3);
            Assertions.assertTrue(context.shouldYield());
            Assertions.assertEquals(2, context.emittedRecords());
            Assertions.assertEquals(4L, context.emittedBytes());
        }
        Assertions.assertEquals(0, records.remainingRecords());
        Assertions.assertEquals(0L, bytes.remainingBytes());
        Assertions.assertTrue(new ManagedPollContext(1, 1L, System.nanoTime()).shouldYield());
    }

    @Test
    void shouldLatchGracefulCloseUntilSchemaCheckpointEnds() {
        ManagedSourceLifecycle lifecycle = runningLifecycle();
        long requestEpoch = lifecycle.beginSchemaChange("SCHEMA", 1L);
        lifecycle.schemaTriggerRequested(requestEpoch);

        lifecycle.gracefulClose();
        Assertions.assertEquals(ManagedSourceLifecycleState.RUNNING, lifecycle.getMainState());
        Assertions.assertTrue(lifecycle.bindSchemaCheckpoint("SCHEMA", 7L, requestEpoch));
        Assertions.assertTrue(lifecycle.checkpointEnded(7L));

        Assertions.assertEquals(ManagedSourceLifecycleState.DRAINING, lifecycle.getMainState());
        Assertions.assertEquals(SchemaChangeSubState.IDLE, lifecycle.getSchemaState());
    }

    @Test
    void shouldFailSchemaChangeOnAbortAndFenceItOnRestore() {
        ManagedSourceLifecycle lifecycle = runningLifecycle();
        long requestEpoch = lifecycle.beginSchemaChange("SCHEMA", 1L);
        lifecycle.schemaTriggerRequested(requestEpoch);
        Assertions.assertTrue(lifecycle.bindSchemaCheckpoint("SCHEMA", 8L, requestEpoch));
        ManagedSourceLifecycle.Snapshot snapshot = lifecycle.snapshot();

        Assertions.assertTrue(lifecycle.checkpointAborted(8L));
        Assertions.assertTrue(lifecycle.isFailed());

        ManagedSourceLifecycle restored = new ManagedSourceLifecycle();
        restored.restoreSnapshot(snapshot);
        Assertions.assertEquals(ManagedSourceLifecycleState.RESTORING, restored.getMainState());
        Assertions.assertEquals(SchemaChangeSubState.IDLE, restored.getSchemaState());
    }

    @Test
    void shouldBlockPollingUntilCheckpointBarrierFinishes() {
        ManagedSourceLifecycle lifecycle = runningLifecycle();

        Assertions.assertTrue(lifecycle.canPoll());
        lifecycle.beginCheckpointBarrier(9L);
        Assertions.assertTrue(lifecycle.isCheckpointBarrierPending());
        Assertions.assertFalse(lifecycle.canPoll());

        ManagedSourceLifecycle.Snapshot snapshot = lifecycle.snapshot();
        lifecycle.finishCheckpointBarrier();
        Assertions.assertFalse(lifecycle.isCheckpointBarrierPending());
        Assertions.assertTrue(lifecycle.canPoll());

        ManagedSourceLifecycle restored = new ManagedSourceLifecycle();
        restored.restoreSnapshot(snapshot);
        restored.finishRestore();
        Assertions.assertFalse(restored.isCheckpointBarrierPending());
        Assertions.assertTrue(restored.canPoll());
    }

    @Test
    void shouldResumeRunningAfterRestoringSavepointStop() {
        ManagedSourceLifecycle stopped = runningLifecycle();
        stopped.gracefulCloseForBarrier();
        Assertions.assertTrue(stopped.isDraining());

        ManagedSourceLifecycle restored = new ManagedSourceLifecycle();
        restored.restoreSnapshot(stopped.checkpointSnapshot());
        restored.finishRestore();
        Assertions.assertEquals(ManagedSourceLifecycleState.RUNNING, restored.getMainState());
        Assertions.assertTrue(restored.canPoll());

        // Draining after genuine end of input must still survive the same barrier.
        ManagedSourceLifecycle finished = runningLifecycle();
        finished.gracefulClose();
        finished.gracefulCloseForBarrier();
        ManagedSourceLifecycle restoredFinished = new ManagedSourceLifecycle();
        restoredFinished.restoreSnapshot(finished.checkpointSnapshot());
        restoredFinished.finishRestore();
        Assertions.assertEquals(
                ManagedSourceLifecycleState.DRAINING, restoredFinished.getMainState());
        Assertions.assertFalse(restoredFinished.canPoll());
    }

    @Test
    void shouldRoundTripAndChecksumReaderCheckpointState() throws Exception {
        ManagedReaderCheckpointState state =
                new ManagedReaderCheckpointState(
                        ManagedSourceRuntimeMode.MANAGED_READER_AND_COORDINATOR,
                        1,
                        2,
                        "digest",
                        "reader-attempt",
                        "coordinator-epoch",
                        5L,
                        new TreeSet<>(),
                        3L,
                        runningLifecycle().snapshot(),
                        Collections.singletonList("split-1"),
                        Collections.singletonList(new byte[] {1, 2, 3}));

        byte[] serialized = ManagedReaderCheckpointStateSerializer.serialize(state);
        ManagedReaderCheckpointState restored =
                ManagedReaderCheckpointStateSerializer.deserialize(serialized);

        Assertions.assertEquals(state.getRuntimeMode(), restored.getRuntimeMode());
        Assertions.assertEquals(5L, restored.getAppliedCommandWatermark());
        Assertions.assertEquals(
                Collections.singletonList("split-1"), restored.getCheckpointOwnedSplitIds());
        Assertions.assertArrayEquals(
                new byte[] {1, 2, 3}, restored.getConnectorSplitStates().get(0));

        serialized[serialized.length - 1] ^= 1;
        Assertions.assertThrows(
                IOException.class,
                () -> ManagedReaderCheckpointStateSerializer.deserialize(serialized));
    }

    @Test
    void shouldRoundTripAndChecksumCoordinatorCheckpointState() throws Exception {
        HashMap<Integer, Long> sequences = new HashMap<>();
        sequences.put(0, 2L);
        ManagedCoordinatorCheckpointState state = coordinatorState(sequences, true);

        byte[] serialized = ManagedCoordinatorCheckpointStateSerializer.serialize(state);
        ManagedCoordinatorCheckpointState restored =
                ManagedCoordinatorCheckpointStateSerializer.deserialize(serialized);

        Assertions.assertEquals(2L, restored.getNextReaderCommandSequences().get(0));
        Assertions.assertEquals(2, restored.getSourceParallelism());
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList(0, 1)), restored.getNoMoreSplitsSubtasks());
        Assertions.assertTrue(restored.isAllReadersNoMoreSplits());
        java.nio.ByteBuffer header = java.nio.ByteBuffer.wrap(serialized);
        Assertions.assertEquals(2, header.getInt(4));
        header.putInt(4, 1);
        Assertions.assertEquals(
                2,
                ManagedCoordinatorCheckpointStateSerializer.deserialize(serialized)
                        .getSourceParallelism());
        header.putInt(4, 3);
        Assertions.assertThrows(
                IOException.class,
                () -> ManagedCoordinatorCheckpointStateSerializer.deserialize(serialized));
        header.putInt(4, 2);

        serialized[serialized.length - 1] ^= 1;
        Assertions.assertThrows(
                IOException.class,
                () -> ManagedCoordinatorCheckpointStateSerializer.deserialize(serialized));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void terminalCloseRequiresMatchingAckAndAppliedCallback(boolean ackFirst) {
        FinalCheckpointGate gate = new FinalCheckpointGate();
        gate.begin(31L, 60_000L);
        gate.acknowledged(30L);
        gate.applied(30L);
        if (ackFirst) {
            gate.acknowledged(31L);
        } else {
            gate.applied(31L);
        }
        Assertions.assertFalse(gate.canClose(System.nanoTime()));
        gate.acknowledged(31L);
        gate.applied(31L);
        Assertions.assertTrue(gate.canClose(System.nanoTime()));
    }

    @SuppressWarnings("unchecked")
    private ManagedSourceCoordinatorRuntime<SourceSplit> coordinator(
            ManagedSourceMemoryBudget budget) {
        SourceSplitEnumeratorTask<SourceSplit> task = Mockito.mock(SourceSplitEnumeratorTask.class);
        TaskExecutionContext context = Mockito.mock(TaskExecutionContext.class);
        Mockito.when(task.getExecutionContext()).thenReturn(context);
        Mockito.when(task.getSourceAction()).thenReturn(Mockito.mock(SourceAction.class));
        Mockito.when(task.getSourceAction().getParallelism()).thenReturn(3);
        Mockito.when(task.getMetricsContext()).thenReturn(new SeaTunnelMetricsContext());
        TaskExecutionService service = Mockito.mock(TaskExecutionService.class);
        Mockito.when(context.getTaskExecutionService()).thenReturn(service);
        Mockito.when(service.getManagedSourceMemoryBudget()).thenReturn(budget);
        ManagedSourceRuntimeConfig config = new ManagedSourceRuntimeConfig();
        config.setAssignmentTrackerMaxEntries(1);
        ManagedSourceRuntimeSelection selection =
                new ManagedSourceRuntimeSelection(
                        ManagedSourceRuntimeMode.MANAGED_READER_AND_COORDINATOR, 1, 1, "digest");
        return new ManagedSourceCoordinatorRuntime<>(
                task,
                Mockito.mock(Serializer.class),
                Mockito.mock(Serializer.class),
                config,
                selection,
                getClass().getClassLoader());
    }

    @Test
    void oneAssignmentCreditDoesNotSerializeReportsFromDifferentReaders() throws Exception {
        ManagedSourceMemoryBudget budget = new ManagedSourceMemoryBudget(4096);
        try (ManagedSourceCoordinatorRuntime<SourceSplit> runtime = coordinator(budget)) {
            for (int chunk = 0; chunk < 2; chunk++) {
                for (int reader = 0; reader < 3; reader++) {
                    SourceCommandEnvelope command =
                            SourceCommandEnvelope.create(
                                    1L,
                                    1L,
                                    "epoch",
                                    "reader-" + reader,
                                    "coordinator",
                                    chunk + 1L,
                                    SourceCommandKind.READER_CHECKPOINT_REPORT,
                                    SourceCommandDurability.CHECKPOINT_COUPLED,
                                    SourceCommandCodec.PAYLOAD_VERSION,
                                    SourceCommandCodec.READER_CHECKPOINT_REPORT_CODEC,
                                    "report-" + reader,
                                    chunk,
                                    2,
                                    SourceCommandCodec.encodeReaderCheckpointReport(
                                            42L,
                                            3L,
                                            Collections.singletonList(
                                                    "split-" + reader + "-" + chunk)));
                    runtime.applyReaderCheckpointReport(reader, command);
                }
                if (chunk == 0) {
                    Assertions.assertTrue(budget.getUsedBytes() > 0L);
                }
            }
            Assertions.assertEquals(0L, budget.getUsedBytes());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void rejectsOldEnumeratorBeforeItCanOpenOrDiscardPendingSplits() {
        try (ManagedSourceCoordinatorRuntime<SourceSplit> runtime =
                coordinator(new ManagedSourceMemoryBudget(4096))) {
            SourceSplitEnumerator<SourceSplit, java.io.Serializable> old =
                    Mockito.mock(SourceSplitEnumerator.class);
            Assertions.assertThrows(IllegalStateException.class, () -> runtime.setEnumerator(old));
            Mockito.verifyNoInteractions(old);
        }
    }

    @Test
    void abortOrTimeoutCannotGrantClose() {
        FinalCheckpointGate gate = new FinalCheckpointGate();
        gate.begin(7L, 100L);
        gate.aborted(6L);
        Assertions.assertThrows(IllegalStateException.class, () -> gate.aborted(7L));
        Assertions.assertThrows(
                IllegalStateException.class,
                () -> gate.canClose(System.nanoTime() + TimeUnit.SECONDS.toNanos(1)));
    }

    @Test
    void assignmentSizingBoundsSerializationAndAccountsForTheReverseProof() throws Exception {
        ManagedSourceRuntimeConfig config = new ManagedSourceRuntimeConfig();
        config.setMaxCommandPayloadBytes(50);
        Serializer<SourceSplit> serializer = Mockito.mock(Serializer.class);
        Mockito.when(serializer.serialize(Mockito.any())).thenReturn(new byte[1]);
        List<SourceSplit> offered = Arrays.asList(() -> "a", () -> "b", () -> "c");
        SourceAssignmentBatch batch =
                new SourceAssignmentBatch(offered, serializer, "target", config, 0L);
        Assertions.assertEquals(Collections.singletonList("a"), batch.ids);
        Mockito.verify(serializer, Mockito.times(2)).serialize(Mockito.any());
        config.setMaxCommandPayloadBytes(48);
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new SourceAssignmentBatch(offered, serializer, "target", config, 0L));
        config.setMaxCommandPayloadBytes(512);
        Assertions.assertTrue(
                new SourceAssignmentBatch(
                                offered,
                                serializer,
                                "target",
                                config,
                                config.getAssignmentTrackerMaxBytes() - 1)
                        .ids.isEmpty());
    }

    @Test
    void newAssignmentEpochDoesNotInheritEndOfInput() {
        ManagedSourceLifecycle finished = runningLifecycle();
        finished.gracefulClose();
        ManagedSourceLifecycle restored = new ManagedSourceLifecycle();
        restored.restoreForNewAssignment(finished.checkpointSnapshot());
        restored.finishRestore();
        Assertions.assertTrue(restored.canPoll());
    }

    @Test
    void shouldRejectInconsistentLifecycleSnapshot() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ManagedSourceLifecycle.Snapshot(
                                ManagedSourceLifecycleState.RUNNING,
                                SchemaChangeSubState.WAITING_END,
                                "",
                                -1L,
                                1L,
                                false));
    }

    @Test
    void shouldAggregateChunkedRestoreOwnershipProof() {
        SplitIdChunkAccumulator accumulator =
                new SplitIdChunkAccumulator(
                        "restore-group", 3, 1024L, new ManagedSourceMemoryBudget(1024L));

        accumulator.add("restore-group", 3, 0, Arrays.asList("split-1", "split-2"));
        accumulator.add("restore-group", 3, 2, Collections.singletonList("split-4"));
        Assertions.assertFalse(accumulator.complete());
        accumulator.add("restore-group", 3, 1, Collections.singletonList("split-3"));

        Assertions.assertTrue(accumulator.complete());
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList("split-1", "split-2", "split-3", "split-4")),
                accumulator.splitIds());
    }

    @Test
    void shouldRejectConflictingOrOversizedRestoreProof() {
        SplitIdChunkAccumulator accumulator =
                new SplitIdChunkAccumulator(
                        "restore-group", 1, 128L, new ManagedSourceMemoryBudget(128L));
        accumulator.add("restore-group", 1, 0, Collections.singletonList("split-1"));

        Assertions.assertThrows(
                IllegalStateException.class,
                () -> accumulator.add("restore-group", 1, 0, Collections.singletonList("split-2")));
        Assertions.assertThrows(
                IllegalStateException.class,
                () ->
                        new SplitIdChunkAccumulator(
                                        "restore-group", 1, 4L, new ManagedSourceMemoryBudget(32L))
                                .add("restore-group", 1, 0, Collections.singletonList("split-1")));
    }

    @Test
    void shouldReleaseRestoreProofMemory() {
        ManagedSourceMemoryBudget budget = new ManagedSourceMemoryBudget(1024L);
        SplitIdChunkAccumulator accumulator =
                new SplitIdChunkAccumulator("restore-group", 1, 1024L, budget);
        accumulator.add("restore-group", 1, 0, Collections.singletonList("split-1"));
        Assertions.assertTrue(budget.getUsedBytes() > 0);

        accumulator.close();

        Assertions.assertEquals(0L, budget.getUsedBytes());
    }

    /** Each state fits the command limit, but the full checkpoint exceeds the reader window. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @SuppressWarnings("unchecked")
    void restoreInstallsSplitsLocallyAndWaitsForProofAdmissionBeforeAcknowledgingEpoch(
            boolean waitingToStart) throws Exception {
        ManagedSourceRuntimeConfig config = new ManagedSourceRuntimeConfig();
        config.setReaderMailboxMaxCommands(config.getReaderReservedControlCommands() + 1);
        ManagedSourceMemoryBudget budget =
                new ManagedSourceMemoryBudget(config.getWorkerMailboxMaxBytes());
        SourceSeaTunnelTask<Object, SourceSplit> task =
                Mockito.mock(SourceSeaTunnelTask.class, Mockito.CALLS_REAL_METHODS);
        TaskExecutionContext context = Mockito.mock(TaskExecutionContext.class);
        TaskExecutionService service = Mockito.mock(TaskExecutionService.class);
        Mockito.when(task.getExecutionContext()).thenReturn(context);
        Mockito.when(task.getMetricsContext()).thenReturn(new SeaTunnelMetricsContext());
        Mockito.when(context.getTaskExecutionService()).thenReturn(service);
        Mockito.when(service.getManagedSourceMemoryBudget()).thenReturn(budget);
        Mockito.when(service.getSeaTunnelConfig()).thenReturn(new SeaTunnelConfig());
        List<SourceCommandEnvelope> sent = new ArrayList<>();
        List<BiConsumer<Object, Throwable>> replies = new ArrayList<>();
        Field field = ManagedCoordinatorCommandOperation.class.getDeclaredField("command");
        field.setAccessible(true);
        Mockito.doAnswer(
                        call -> {
                            sent.add((SourceCommandEnvelope) field.get(call.getArgument(0)));
                            InvocationFuture<Object> future = Mockito.mock(InvocationFuture.class);
                            Mockito.doAnswer(
                                            completion -> {
                                                replies.add(completion.getArgument(0));
                                                return future;
                                            })
                                    .when(future)
                                    .whenComplete(Mockito.any());
                            return future;
                        })
                .when(context)
                .sendToMember(
                        Mockito.any(ManagedCoordinatorCommandOperation.class),
                        Mockito.any(Address.class));

        TaskLocation location = new TaskLocation(new TaskGroupLocation(1L, 1, 1L), 2L, 0);
        ManagedSourceRuntimeMode mode = ManagedSourceRuntimeMode.MANAGED_READER_AND_COORDINATOR;
        ManagedSourceRuntimeSelection selection =
                new ManagedSourceRuntimeSelection(mode, 1, 1, "digest");
        ManagedSourceReader<Object, SourceSplit> reader = Mockito.mock(ManagedSourceReader.class);
        Mockito.when(reader.pollNextManaged(Mockito.any(), Mockito.any()))
                .thenReturn(PollStatus.MORE_AVAILABLE);
        Serializer<SourceSplit> serializer = Mockito.mock(Serializer.class);
        Mockito.when(serializer.deserialize(Mockito.any(byte[].class)))
                .thenAnswer(
                        call -> {
                            byte[] bytes = call.getArgument(0);
                            return (SourceSplit) () -> "split-" + bytes[0];
                        });
        ManagedSourceReaderRuntime<Object, SourceSplit> runtime =
                new ManagedSourceReaderRuntime<>(
                        task,
                        Mockito.mock(SourceAction.class),
                        location,
                        location,
                        new Address("localhost", 5801),
                        reader,
                        serializer,
                        Mockito.mock(SeaTunnelSourceCollector.class),
                        config,
                        selection);
        if (waitingToStart) {
            SourceFlowLifeCycle<?, ?> flow =
                    Mockito.mock(SourceFlowLifeCycle.class, Mockito.CALLS_REAL_METHODS);
            setField(SourceFlowLifeCycle.class, "runtimeSelection", flow, selection);
            setField(SourceFlowLifeCycle.class, "managedReaderRuntime", flow, runtime);
            setField(SeaTunnelTask.class, "startFlowLifeCycle", task, flow);
            setField(SeaTunnelTask.class, "currState", task, SeaTunnelTaskState.READY_START);
            setField(AbstractTask.class, "progress", task, new Progress());
        }
        List<byte[]> states = new ArrayList<>();
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 9; i++) {
            byte[] state = new byte[480 * 1024];
            state[0] = (byte) i;
            states.add(state);
            ids.add("split-" + i);
        }
        try {
            runtime.restoreMetadata(
                    new ManagedReaderCheckpointState(
                            mode,
                            1,
                            1,
                            "digest",
                            "old-reader",
                            "old-epoch",
                            0L,
                            new TreeSet<>(),
                            0L,
                            runningLifecycle().checkpointSnapshot(),
                            ids,
                            states));
            SourceCommandEnvelope epoch =
                    SourceCommandEnvelope.create(
                            1L,
                            location.getTaskID(),
                            "epoch",
                            "coordinator",
                            runtime.getReaderAttemptId(),
                            1L,
                            SourceCommandKind.READER_EPOCH_START,
                            SourceCommandDurability.RECONSTRUCTABLE,
                            SourceCommandCodec.PAYLOAD_VERSION,
                            SourceCommandCodec.EMPTY_CODEC,
                            "",
                            0,
                            1,
                            new byte[0]);
            Assertions.assertEquals(
                    SourceCommandAdmissionStatus.ACCEPTED, runtime.admitCommand(epoch).getStatus());
            runReaderTurn(task, runtime, waitingToStart, true);
            Assertions.assertFalse(
                    sent.isEmpty(), "The epoch handshake must progress before the start signal");
            Assertions.assertFalse(runtime.isReady());
            runReaderTurn(task, runtime, waitingToStart, false);
            Mockito.verify(reader)
                    .addSplits(
                            Mockito.argThat(
                                    splits ->
                                            splits.stream()
                                                    .map(SourceSplit::splitId)
                                                    .collect(java.util.stream.Collectors.toList())
                                                    .equals(ids)));
            Assertions.assertEquals(1, sent.size());
            SourceCommandEnvelope chunk = sent.get(0);
            Assertions.assertEquals(SourceCommandKind.RESTORED_SPLITS, chunk.getKind());
            Assertions.assertEquals(0, chunk.getChunkIndex());
            Assertions.assertEquals(1, chunk.getChunkCount());
            Assertions.assertEquals(chunk.estimatedSizeBytes(), budget.getUsedBytes());
            Assertions.assertEquals(ids, SourceCommandCodec.decodeRestoreProof(chunk.getPayload()));
            replies.get(0)
                    .accept(
                            SourceCommandAdmissionAck.of(
                                    SourceCommandAdmissionStatus.DUPLICATE, chunk, 2L, 0L, ""),
                            null);
            runReaderTurn(task, runtime, waitingToStart, true);
            Assertions.assertTrue(runtime.isReady());
            Assertions.assertEquals(2, sent.size());
            Assertions.assertEquals(SourceCommandKind.COMMAND_APPLIED, sent.get(1).getKind());
            Assertions.assertEquals(
                    epoch.getCommandId(),
                    SourceCommandCodec.decodeCommandApplied(sent.get(1).getPayload())
                            .getCommandId());
            if (waitingToStart) {
                SourceCommandEnvelope proof = sent.get(1);
                SourceCommandEnvelope assignment =
                        SourceCommandEnvelope.create(
                                1L,
                                location.getTaskID(),
                                "epoch",
                                "coordinator",
                                runtime.getReaderAttemptId(),
                                2L,
                                SourceCommandKind.ASSIGN_SPLITS,
                                SourceCommandDurability.CHECKPOINT_COUPLED,
                                SourceCommandCodec.PAYLOAD_VERSION,
                                SourceCommandCodec.SPLIT_ASSIGNMENT_CODEC,
                                "group",
                                0,
                                1,
                                SourceCommandCodec.encodeSplitAssignment(
                                        Collections.singletonList("split-99"),
                                        Collections.singletonList(new byte[] {99})));
                Mockito.doAnswer(
                                call -> {
                                    runtime.requestSplit();
                                    return null;
                                })
                        .when(reader)
                        .addSplits(Mockito.anyList());
                Assertions.assertEquals(
                        SourceCommandAdmissionStatus.ACCEPTED,
                        runtime.admitCommand(assignment).getStatus());
                Assertions.assertFalse(runtime.runOneControlTurn());
                Assertions.assertEquals(2, sent.size());
                replies.get(1)
                        .accept(
                                SourceCommandAdmissionAck.of(
                                        SourceCommandAdmissionStatus.ACCEPTED,
                                        proof,
                                        proof.getSenderSequence() + 1L,
                                        0L,
                                        ""),
                                null);
                task.call();
                task.call();
                Assertions.assertEquals(3, sent.size());
                SourceCommandEnvelope applied = sent.get(2);
                Assertions.assertEquals(SourceCommandKind.COMMAND_APPLIED, applied.getKind());
                replies.get(2)
                        .accept(
                                SourceCommandAdmissionAck.of(
                                        SourceCommandAdmissionStatus.ACCEPTED,
                                        applied,
                                        applied.getSenderSequence() + 1L,
                                        0L,
                                        ""),
                                null);
                task.call();
                Assertions.assertEquals(0L, budget.getUsedBytes());
                Assertions.assertTrue(runtime.runOneTurn());
                Assertions.assertEquals(SourceCommandKind.REQUEST_SPLIT, sent.get(3).getKind());
                Mockito.verify(reader, Mockito.never())
                        .pollNextManaged(Mockito.any(), Mockito.any());
                Assertions.assertTrue(runtime.runOneTurn());
                Mockito.verify(reader).pollNextManaged(Mockito.any(), Mockito.any());
            }
        } finally {
            runtime.close();
        }
        Assertions.assertEquals(0L, budget.getUsedBytes());
    }

    private static void runReaderTurn(
            SourceSeaTunnelTask<?, ?> task,
            ManagedSourceReaderRuntime<?, ?> runtime,
            boolean waitingToStart,
            boolean expectedProgress)
            throws Exception {
        if (waitingToStart) {
            task.call();
        } else {
            Assertions.assertEquals(expectedProgress, runtime.runOneTurn());
        }
    }

    private static void setField(Class<?> owner, String name, Object target, Object value)
            throws ReflectiveOperationException {
        Field field = owner.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static ManagedSourceLifecycle runningLifecycle() {
        ManagedSourceLifecycle lifecycle = new ManagedSourceLifecycle();
        lifecycle.startRestore();
        lifecycle.finishRestore();
        return lifecycle;
    }

    private static ManagedCoordinatorCheckpointState coordinatorState(
            HashMap<Integer, Long> sequences, boolean allReadersNoMoreSplits) {
        return new ManagedCoordinatorCheckpointState(
                ManagedSourceRuntimeMode.MANAGED_READER_AND_COORDINATOR,
                1,
                2,
                "digest",
                2,
                new byte[] {1},
                new byte[] {2},
                sequences,
                new HashSet<>(Arrays.asList(0, 1)),
                allReadersNoMoreSplits,
                4L);
    }
}
