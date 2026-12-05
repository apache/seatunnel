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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.rpc.SchemaChangeGateway;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.record.Barrier;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

/**
 * Messages exchanged by source readers, enumerators, writers, committers and the coordinator.
 * Completion carries the acknowledgement or failure of the original invocation. The gateway must
 * not resend a mutation on a different transport after an ambiguous failure.
 */
public interface WorkerTaskGateway extends SchemaChangeGateway<TaskLocation> {
    /** Retrieves the last task report when the cluster uses coordinator-local metrics storage. */
    SeaTunnelMetricsContext readCoordinatorTaskMetrics(TaskLocation task);

    /** Resolves a task's current worker, or returns null until it has an assignment. */
    MemberEndpoint assignedWorker(TaskLocation task)
            throws InterruptedException, ExecutionException;

    /** Reports a task state transition to the coordinator. */
    CompletionStage<Object> reportStatus(TaskLocation task, SeaTunnelTaskState status);

    /** Acknowledges a snapshot with all locally collected subtask states. */
    CompletionStage<Object> acknowledgeCheckpoint(
            TaskLocation task, CheckpointBarrier barrier, List<ActionSubtaskState> states);

    /** Reports a failed asynchronous checkpoint or task callback to the current coordinator. */
    CompletionStage<Object> reportCheckpointError(TaskLocation task, Throwable failure);

    /** Tells the coordinator that an unbounded source reader became idle. */
    CompletionStage<Object> closeIdleReader(long jobId, TaskLocation task);

    /** Signals the coordinator to trigger the final checkpoint. */
    CompletionStage<Object> notifyLastCheckpoint(long jobId, TaskLocation task);

    /** Delivers a barrier to the target task. */
    CompletionStage<Object> deliverBarrier(
            Barrier barrier, TaskLocation target, MemberEndpoint member);

    /** Delivers serialized splits to a reader. An empty list signals no more splits. */
    CompletionStage<Object> assignSplits(
            TaskLocation reader, List<byte[]> splits, MemberEndpoint member);

    /** Delivers an enumerator event to a reader. Callers may leave this future unobserved. */
    CompletionStage<Object> sendEnumeratorEvent(
            TaskLocation reader, TaskLocation enumerator, SourceEvent event, MemberEndpoint member);

    /** Notifies the enumerator that a reader reached end of input. */
    CompletionStage<Object> readerFinished(
            TaskLocation reader, TaskLocation enumerator, MemberEndpoint member);

    /** Registers a reader with its enumerator. */
    CompletionStage<Object> registerReader(
            TaskLocation reader, TaskLocation enumerator, MemberEndpoint member);

    /** Asks the enumerator for another split. */
    CompletionStage<Object> requestSplit(
            TaskLocation reader, TaskLocation enumerator, MemberEndpoint member);

    /** Delivers a reader event to its enumerator. */
    CompletionStage<Object> sendReaderEvent(
            TaskLocation enumerator, TaskLocation reader, SourceEvent event, MemberEndpoint member);

    /** Returns checkpoint-restored splits before a reader registers again. */
    CompletionStage<Object> restoreSplits(
            TaskLocation enumerator, List<byte[]> splits, int index, MemberEndpoint member);

    /** Registers a sink writer with its aggregated committer. */
    CompletionStage<Object> registerWriter(
            TaskLocation writer, TaskLocation committer, MemberEndpoint member);

    /** Delivers serialized committables for a checkpoint, including an absent commit payload. */
    CompletionStage<Object> prepareCommit(
            Barrier barrier, TaskLocation committer, byte[] commitInfo, MemberEndpoint member);
}
