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

package org.apache.seatunnel.engine.server.rpc.hazelcast;

import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.protocol.TaskCommandProtocol.Command;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeAfterCheckpointOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeBeforeCheckpointOperation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.rpc.WorkerTaskGateway;
import org.apache.seatunnel.engine.server.task.operation.ReadCoordinatorTaskMetricsOperation;
import org.apache.seatunnel.engine.server.task.operation.checkpoint.BarrierFlowOperation;
import org.apache.seatunnel.engine.server.task.operation.sink.SinkPrepareCommitOperation;
import org.apache.seatunnel.engine.server.task.operation.sink.SinkRegisterOperation;
import org.apache.seatunnel.engine.server.task.operation.source.AssignSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.CloseIdleReaderOperation;
import org.apache.seatunnel.engine.server.task.operation.source.LastCheckpointNotifyOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RequestSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RestoredSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceEnumeratorEventOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceNoMoreElementOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceReaderEventOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceRegisterOperation;
import org.apache.seatunnel.engine.server.task.record.Barrier;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

import static org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints.toAddress;
import static org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints.toEndpoint;

/** Sends worker mutations using the operation classes and serialization IDs of 3.1.0. */
public final class HazelcastWorkerTaskGateway
        implements WorkerTaskGateway, LegacySchemaChangeTask.Transport {
    private final NodeEngine nodeEngine;
    private final Address pinnedCoordinator;

    public HazelcastWorkerTaskGateway(NodeEngine nodeEngine) {
        this(nodeEngine, null);
    }

    private HazelcastWorkerTaskGateway(NodeEngine nodeEngine, Address pinnedCoordinator) {
        this.nodeEngine = nodeEngine;
        this.pinnedCoordinator = pinnedCoordinator;
    }

    HazelcastWorkerTaskGateway forCoordinator(MemberEndpoint coordinator) {
        return new HazelcastWorkerTaskGateway(nodeEngine, toAddress(coordinator));
    }

    private Address coordinator() {
        return pinnedCoordinator != null
                ? pinnedCoordinator
                : NodeEngineUtil.requireCoordinator(nodeEngine);
    }

    private <T> InvocationFuture<T> sendToCoordinator(Operation operation) {
        return NodeEngineUtil.sendOperationToMemberNode(nodeEngine, operation, coordinator());
    }

    @Override
    public SeaTunnelMetricsContext readCoordinatorTaskMetrics(TaskLocation task) {
        return this.<SeaTunnelMetricsContext>sendToCoordinator(
                        new ReadCoordinatorTaskMetricsOperation(task))
                .join();
    }

    @Override
    public MemberEndpoint assignedWorker(TaskLocation task)
            throws InterruptedException, ExecutionException {
        Address address = HazelcastTaskGroupQueries.address(nodeEngine, coordinator(), task);
        return address == null ? null : toEndpoint(address);
    }

    @Override
    public CompletionStage<Object> reportStatus(TaskLocation task, SeaTunnelTaskState status) {
        return sendToCoordinator(new TaskReportStatusOperation(task, status));
    }

    @Override
    public CompletionStage<Object> acknowledgeCheckpoint(
            TaskLocation task, CheckpointBarrier barrier, List<ActionSubtaskState> states) {
        return sendToCoordinator(new TaskAcknowledgeOperation(task, barrier, states));
    }

    @Override
    public CompletionStage<Object> reportCheckpointError(TaskLocation task, Throwable failure) {
        return sendToCoordinator(new CheckpointErrorReportOperation(task, failure));
    }

    @Override
    public InvocationFuture<Object> schemaChangeBeforeCheckpoint(TaskLocation task) {
        return sendToCoordinator(new TriggerSchemaChangeBeforeCheckpointOperation(task));
    }

    @Override
    public InvocationFuture<Object> schemaChangeAfterCheckpoint(TaskLocation task) {
        return sendToCoordinator(new TriggerSchemaChangeAfterCheckpointOperation(task));
    }

    @Override
    public CompletionStage<Object> closeIdleReader(long jobId, TaskLocation task) {
        return HazelcastTaskCommands.send(
                nodeEngine,
                coordinator(),
                false,
                Command.CLOSE_IDLE_READER,
                task,
                jobId,
                () -> new CloseIdleReaderOperation(jobId, task));
    }

    @Override
    public CompletionStage<Object> notifyLastCheckpoint(long jobId, TaskLocation task) {
        return HazelcastTaskCommands.send(
                nodeEngine,
                coordinator(),
                false,
                Command.READY_TO_CLOSE,
                task,
                jobId,
                () -> new LastCheckpointNotifyOperation(jobId, task));
    }

    @Override
    public CompletionStage<Object> deliverBarrier(
            Barrier barrier, TaskLocation target, MemberEndpoint member) {
        return NodeEngineUtil.sendOperationToMemberNode(
                nodeEngine, new BarrierFlowOperation(barrier, target), toAddress(member));
    }

    @Override
    public CompletionStage<Object> assignSplits(
            TaskLocation reader, List<byte[]> splits, MemberEndpoint member) {
        return NodeEngineUtil.sendOperationToMemberNode(
                nodeEngine, new AssignSplitOperation<>(reader, splits), toAddress(member));
    }

    @Override
    public CompletionStage<Object> sendEnumeratorEvent(
            TaskLocation reader,
            TaskLocation enumerator,
            SourceEvent event,
            MemberEndpoint member) {
        return NodeEngineUtil.sendOperationToMemberNode(
                nodeEngine,
                new SourceEnumeratorEventOperation(reader, enumerator, event),
                toAddress(member));
    }

    @Override
    public CompletionStage<Object> readerFinished(
            TaskLocation reader, TaskLocation enumerator, MemberEndpoint member) {
        return NodeEngineUtil.sendOperationToMemberNode(
                nodeEngine,
                new SourceNoMoreElementOperation(reader, enumerator),
                toAddress(member));
    }

    @Override
    public CompletionStage<Object> registerReader(
            TaskLocation reader, TaskLocation enumerator, MemberEndpoint member) {
        return NodeEngineUtil.sendOperationToMemberNode(
                nodeEngine, new SourceRegisterOperation(reader, enumerator), toAddress(member));
    }

    @Override
    public CompletionStage<Object> requestSplit(
            TaskLocation reader, TaskLocation enumerator, MemberEndpoint member) {
        return NodeEngineUtil.sendOperationToMemberNode(
                nodeEngine, new RequestSplitOperation(reader, enumerator), toAddress(member));
    }

    @Override
    public CompletionStage<Object> sendReaderEvent(
            TaskLocation enumerator,
            TaskLocation reader,
            SourceEvent event,
            MemberEndpoint member) {
        return NodeEngineUtil.sendOperationToMemberNode(
                nodeEngine,
                new SourceReaderEventOperation(enumerator, reader, event),
                toAddress(member));
    }

    @Override
    public CompletionStage<Object> restoreSplits(
            TaskLocation enumerator, List<byte[]> splits, int index, MemberEndpoint member) {
        return NodeEngineUtil.sendOperationToMemberNode(
                nodeEngine,
                new RestoredSplitOperation(enumerator, splits, index),
                toAddress(member));
    }

    @Override
    public CompletionStage<Object> registerWriter(
            TaskLocation writer, TaskLocation committer, MemberEndpoint member) {
        return NodeEngineUtil.sendOperationToMemberNode(
                nodeEngine, new SinkRegisterOperation(writer, committer), toAddress(member));
    }

    @Override
    public CompletionStage<Object> prepareCommit(
            Barrier barrier, TaskLocation committer, byte[] commitInfo, MemberEndpoint member) {
        return NodeEngineUtil.sendOperationToMemberNode(
                nodeEngine,
                new SinkPrepareCommitOperation<>(barrier, committer, commitInfo),
                toAddress(member));
    }
}
