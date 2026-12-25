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

package org.apache.seatunnel.engine.server.task.flow;

import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.Record;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.SeaTunnelTask;
import org.apache.seatunnel.engine.server.task.record.Barrier;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

class SinkFlowLifeCycleCommitTest {

    private static final TaskLocation TASK_LOCATION =
            new TaskLocation(new TaskGroupLocation(1L, 1, 1L), 2L, 0);

    @Test
    @SuppressWarnings("unchecked")
    void testToleratedCheckpointCommitInfoCarriedForwardAndCommittedInOrder() throws Exception {
        SinkCommitter<String> committer = Mockito.mock(SinkCommitter.class);
        SinkWriter<SeaTunnelRow, String, Void> writer = Mockito.mock(SinkWriter.class);
        Mockito.when(writer.prepareCommit(1L)).thenReturn(Optional.of("txn-1"));
        Mockito.when(writer.prepareCommit(2L)).thenReturn(Optional.of("txn-2"));
        Mockito.when(writer.snapshotState(Mockito.anyLong())).thenReturn(Collections.emptyList());

        SeaTunnelMetricsContext metrics = new SeaTunnelMetricsContext();
        SinkFlowLifeCycle<SeaTunnelRow, String, Void, Void> flow =
                createFlow(committer, writer, metrics);

        flow.received(new Record<>(new SeaTunnelRow(new Object[] {1})));
        flow.received(
                new Record<>(new CheckpointBarrier(1L, 100L, CheckpointType.CHECKPOINT_TYPE)));
        flow.received(new Record<>(new SeaTunnelRow(new Object[] {2})));
        flow.received(
                new Record<>(new CheckpointBarrier(2L, 200L, CheckpointType.CHECKPOINT_TYPE)));

        // Checkpoint 1 timed out and was tolerated; checkpoint 2 completes and must commit both.
        flow.notifyCheckpointComplete(2L);

        ArgumentCaptor<List<String>> commitCaptor = ArgumentCaptor.forClass(List.class);
        Mockito.verify(committer).commit(commitCaptor.capture());
        Assertions.assertEquals(Arrays.asList("txn-1", "txn-2"), commitCaptor.getValue());
        Assertions.assertEquals(2L, metrics.counter(MetricNames.SINK_COMMITTED_COUNT).getCount());

        // Subsequent duplicate completion notification must not re-commit already committed infos.
        flow.notifyCheckpointComplete(2L);
        Mockito.verifyNoMoreInteractions(committer);
    }

    @Test
    @SuppressWarnings("unchecked")
    void testCarriedForwardCommitInfoCommittedWhenNextCheckpointIsEmpty() throws Exception {
        SinkCommitter<String> committer = Mockito.mock(SinkCommitter.class);
        SinkWriter<SeaTunnelRow, String, Void> writer = Mockito.mock(SinkWriter.class);
        Mockito.when(writer.prepareCommit(1L)).thenReturn(Optional.of("txn-1"));
        Mockito.when(writer.prepareCommit(2L)).thenReturn(Optional.empty());
        Mockito.when(writer.snapshotState(Mockito.anyLong())).thenReturn(Collections.emptyList());

        SinkFlowLifeCycle<SeaTunnelRow, String, Void, Void> flow =
                createFlow(committer, writer, new SeaTunnelMetricsContext());

        flow.received(
                new Record<>(new CheckpointBarrier(1L, 100L, CheckpointType.CHECKPOINT_TYPE)));
        flow.received(
                new Record<>(new CheckpointBarrier(2L, 200L, CheckpointType.CHECKPOINT_TYPE)));

        flow.notifyCheckpointComplete(2L);

        ArgumentCaptor<List<String>> commitCaptor = ArgumentCaptor.forClass(List.class);
        Mockito.verify(committer).commit(commitCaptor.capture());
        Assertions.assertEquals(Collections.singletonList("txn-1"), commitCaptor.getValue());
    }

    @Test
    @SuppressWarnings("unchecked")
    void testAbortPreparedWriterOnlyRemovesFailedCheckpoint() throws Exception {
        SinkCommitter<String> committer = Mockito.mock(SinkCommitter.class);
        SinkWriter<SeaTunnelRow, String, Void> writer = Mockito.mock(SinkWriter.class);
        Mockito.when(writer.prepareCommit(1L)).thenReturn(Optional.of("txn-1"));
        Mockito.when(writer.prepareCommit(2L)).thenReturn(Optional.of("txn-2"));
        Mockito.when(writer.snapshotState(1L)).thenReturn(Collections.emptyList());
        Mockito.when(writer.snapshotState(2L)).thenThrow(new IOException("snapshot boom"));

        SinkFlowLifeCycle<SeaTunnelRow, String, Void, Void> flow =
                createFlow(committer, writer, new SeaTunnelMetricsContext());

        flow.received(
                new Record<>(new CheckpointBarrier(1L, 100L, CheckpointType.CHECKPOINT_TYPE)));
        Assertions.assertThrows(
                RuntimeException.class,
                () ->
                        flow.received(
                                new Record<>(
                                        new CheckpointBarrier(
                                                2L, 200L, CheckpointType.CHECKPOINT_TYPE))));

        Mockito.verify(writer).abortPrepare();
        flow.notifyCheckpointComplete(2L);
        ArgumentCaptor<List<String>> commitCaptor = ArgumentCaptor.forClass(List.class);
        Mockito.verify(committer).commit(commitCaptor.capture());
        Assertions.assertEquals(Collections.singletonList("txn-1"), commitCaptor.getValue());
    }

    @Test
    @SuppressWarnings("unchecked")
    void testNotifyCheckpointAbortedOnlyAbortsTargetCheckpoint() throws Exception {
        SinkCommitter<String> committer = Mockito.mock(SinkCommitter.class);
        SinkWriter<SeaTunnelRow, String, Void> writer = Mockito.mock(SinkWriter.class);
        Mockito.when(writer.prepareCommit(1L)).thenReturn(Optional.of("txn-1"));
        Mockito.when(writer.prepareCommit(2L)).thenReturn(Optional.of("txn-2"));
        Mockito.when(writer.snapshotState(Mockito.anyLong())).thenReturn(Collections.emptyList());

        SinkFlowLifeCycle<SeaTunnelRow, String, Void, Void> flow =
                createFlow(committer, writer, new SeaTunnelMetricsContext());

        flow.received(
                new Record<>(new CheckpointBarrier(1L, 100L, CheckpointType.CHECKPOINT_TYPE)));
        flow.received(
                new Record<>(new CheckpointBarrier(2L, 200L, CheckpointType.CHECKPOINT_TYPE)));

        flow.notifyCheckpointAborted(1L);
        Mockito.verify(committer).abort(Collections.singletonList("txn-1"));

        flow.notifyCheckpointComplete(2L);
        Mockito.verify(committer).commit(Collections.singletonList("txn-2"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void testDirectCommitterPersistsAndRestoresCarriedForwardCommitInfosAcrossCrashBeforeNotify()
            throws Exception {
        SinkCommitter<String> crashedCommitter = Mockito.mock(SinkCommitter.class);
        SinkWriter<SeaTunnelRow, String, Void> crashedWriter = Mockito.mock(SinkWriter.class);
        Mockito.when(crashedWriter.prepareCommit(1L)).thenReturn(Optional.of("txn-1"));
        Mockito.when(crashedWriter.prepareCommit(2L)).thenReturn(Optional.of("txn-2"));
        Mockito.when(crashedWriter.snapshotState(Mockito.anyLong()))
                .thenReturn(Collections.emptyList());

        SeaTunnelTask crashedTask = Mockito.mock(SeaTunnelTask.class);
        Mockito.when(crashedTask.isObservabilityEnabled()).thenReturn(true);
        Serializer<String> commitInfoSerializer = new DefaultSerializer<>();

        SinkFlowLifeCycle<SeaTunnelRow, String, Void, Void> crashedFlow =
                createFlow(
                        crashedCommitter,
                        crashedWriter,
                        new SeaTunnelMetricsContext(),
                        crashedTask,
                        Optional.of(commitInfoSerializer));

        CheckpointBarrier barrier1 =
                new CheckpointBarrier(1L, 100L, CheckpointType.CHECKPOINT_TYPE);
        CheckpointBarrier barrier2 =
                new CheckpointBarrier(2L, 200L, CheckpointType.CHECKPOINT_TYPE);
        crashedFlow.received(new Record<>(barrier1));
        crashedFlow.received(new Record<>(barrier2));

        // Capture the committer state persisted at checkpoint 2 without invoking
        // notifyCheckpointComplete (simulating a worker crash after checkpoint storage write).
        ArgumentCaptor<Barrier> barrierCaptor = ArgumentCaptor.forClass(Barrier.class);
        ArgumentCaptor<ActionStateKey> keyCaptor = ArgumentCaptor.forClass(ActionStateKey.class);
        ArgumentCaptor<List<byte[]>> stateCaptor = ArgumentCaptor.forClass(List.class);
        Mockito.verify(crashedTask, Mockito.atLeastOnce())
                .addState(barrierCaptor.capture(), keyCaptor.capture(), stateCaptor.capture());

        ActionStateKey expectedCommitterKey = ActionStateKey.ofCommitter(crashedFlow.getAction());
        List<byte[]> persistedCp2CommitState = null;
        for (int i = 0; i < barrierCaptor.getAllValues().size(); i++) {
            if (barrierCaptor.getAllValues().get(i).getId() == 2L
                    && expectedCommitterKey.equals(keyCaptor.getAllValues().get(i))) {
                persistedCp2CommitState = stateCaptor.getAllValues().get(i);
            }
        }
        Assertions.assertNotNull(
                persistedCp2CommitState,
                "Checkpoint 2 must persist direct committer state under ActionStateKey.ofCommitter");
        Assertions.assertEquals(2, persistedCp2CommitState.size());
        Mockito.verifyNoInteractions(crashedCommitter);

        // Restore a fresh SinkFlowLifeCycle instance from checkpoint 2's persisted committer state.
        SinkCommitter<String> restoredCommitter = Mockito.mock(SinkCommitter.class);
        SinkWriter<SeaTunnelRow, String, Void> restoredWriter = Mockito.mock(SinkWriter.class);
        SinkFlowLifeCycle<SeaTunnelRow, String, Void, Void> restoredFlow =
                createFlow(
                        restoredCommitter,
                        restoredWriter,
                        new SeaTunnelMetricsContext(),
                        Mockito.mock(SeaTunnelTask.class),
                        Optional.of(commitInfoSerializer));

        restoredFlow.restoreCommitterState(
                Collections.singletonList(
                        new ActionSubtaskState(expectedCommitterKey, 0, persistedCp2CommitState)));

        ArgumentCaptor<List<String>> commitCaptor = ArgumentCaptor.forClass(List.class);
        Mockito.verify(restoredCommitter).commit(commitCaptor.capture());
        Assertions.assertEquals(Arrays.asList("txn-1", "txn-2"), commitCaptor.getValue());

        // Restoring an older checkpoint without committer state is a safe no-op.
        restoredFlow.restoreCommitterState(Collections.emptyList());
        Mockito.verifyNoMoreInteractions(restoredCommitter);
    }

    @SuppressWarnings("unchecked")
    private SinkFlowLifeCycle<SeaTunnelRow, String, Void, Void> createFlow(
            SinkCommitter<String> committer,
            SinkWriter<SeaTunnelRow, String, Void> writer,
            SeaTunnelMetricsContext metrics)
            throws Exception {
        SeaTunnelTask task = Mockito.mock(SeaTunnelTask.class);
        Mockito.when(task.isObservabilityEnabled()).thenReturn(true);
        return createFlow(committer, writer, metrics, task, Optional.empty());
    }

    @SuppressWarnings("unchecked")
    private SinkFlowLifeCycle<SeaTunnelRow, String, Void, Void> createFlow(
            SinkCommitter<String> committer,
            SinkWriter<SeaTunnelRow, String, Void> writer,
            SeaTunnelMetricsContext metrics,
            SeaTunnelTask task,
            Optional<Serializer<String>> commitInfoSerializer)
            throws Exception {
        SeaTunnelSink<SeaTunnelRow, Void, String, Void> sink = Mockito.mock(SeaTunnelSink.class);
        Mockito.when(sink.getWriteCatalogTable()).thenReturn(Optional.empty());
        Mockito.when(sink.getCommitInfoSerializer()).thenReturn(commitInfoSerializer);
        Mockito.when(sink.getWriterStateSerializer()).thenReturn(Optional.empty());
        Mockito.when(sink.createCommitter()).thenReturn(Optional.of(committer));

        SinkAction<SeaTunnelRow, Void, String, Void> action =
                new SinkAction<>(7L, "sink", sink, Collections.emptySet(), Collections.emptySet());

        SinkFlowLifeCycle<SeaTunnelRow, String, Void, Void> flow =
                new SinkFlowLifeCycle<>(
                        action,
                        TASK_LOCATION,
                        0,
                        task,
                        null,
                        false,
                        new CompletableFuture<>(),
                        metrics);
        flow.init();
        Field writerField = SinkFlowLifeCycle.class.getDeclaredField("writer");
        writerField.setAccessible(true);
        writerField.set(flow, writer);
        return flow;
    }
}
