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

package org.apache.seatunnel.engine.server.checkpoint.hazelcast;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastClusterMembership;
import org.apache.seatunnel.engine.protocol.TaskCommandProtocol.Command;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointTaskGateway;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointBarrierTriggerOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointEndOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskRestoreOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskStartOperation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.rpc.hazelcast.HazelcastTaskCommands;
import org.apache.seatunnel.engine.server.task.operation.TaskOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.Supplier;

/** Sends each command using the operation type, factory ID and arguments supported by 3.1. */
public final class HazelcastCheckpointTaskGateway implements CheckpointTaskGateway {
    private final NodeEngine node;
    private final Function<TaskGroupLocation, MemberEndpoint> taskOwners;

    private final Function<TaskOperation, InvocationFuture<?>> releasedSender;

    public HazelcastCheckpointTaskGateway(
            NodeEngine node, Function<TaskGroupLocation, MemberEndpoint> taskOwners) {
        this(node, taskOwners, null);
    }

    private HazelcastCheckpointTaskGateway(
            NodeEngine node,
            Function<TaskGroupLocation, MemberEndpoint> taskOwners,
            Function<TaskOperation, InvocationFuture<?>> releasedSender) {
        this.node = node;
        this.taskOwners = taskOwners;
        this.releasedSender = releasedSender;
    }

    /** Pins legacy calls to the owner whose protocol support was checked before dispatch. */
    public CheckpointTaskGateway forOwner(MemberEndpoint owner) {
        return new HazelcastCheckpointTaskGateway(node, ignored -> owner, releasedSender);
    }

    /** Uses original invocation futures for callers linked to the 3.1 Java return descriptors. */
    public CheckpointTaskGateway legacyProtocol() {
        return releasedSender == null ? legacyProtocol(this::invokeOperation) : this;
    }

    /** Dispatches the released operation objects through a 3.1 checkpoint manager's override. */
    public CheckpointTaskGateway legacyProtocol(
            Function<TaskOperation, InvocationFuture<?>> sender) {
        return new HazelcastCheckpointTaskGateway(node, taskOwners, sender);
    }

    @Override
    public CompletionStage<?> start(TaskLocation task) {
        return sendCommand(Command.START_TASK, task, 0, () -> new NotifyTaskStartOperation(task));
    }

    @Override
    public CompletionStage<?> restore(TaskLocation task, List<ActionSubtaskState> states) {
        return send(new NotifyTaskRestoreOperation(task, states));
    }

    @Override
    public CompletionStage<?> trigger(TaskLocation task, CheckpointBarrier barrier) {
        return send(new CheckpointBarrierTriggerOperation(barrier, task));
    }

    @Override
    public CompletionStage<?> completed(TaskLocation task, long checkpointId) {
        return sendCommand(
                Command.CHECKPOINT_COMPLETE,
                task,
                checkpointId,
                () -> new CheckpointFinishedOperation(task, checkpointId, true));
    }

    @Override
    public CompletionStage<?> ended(TaskLocation task, long checkpointId) {
        return sendCommand(
                Command.CHECKPOINT_END,
                task,
                checkpointId,
                () -> new CheckpointEndOperation(task, checkpointId, true));
    }

    private CompletionStage<?> sendCommand(
            Command command, TaskLocation task, long argument, Supplier<TaskOperation> legacy) {
        if (releasedSender != null) {
            return releasedSender.apply(legacy.get());
        }
        MemberEndpoint owner = taskOwners.apply(task.getTaskGroupLocation());
        return HazelcastTaskCommands.send(
                node,
                HazelcastClusterMembership.address(owner),
                false,
                command,
                task,
                argument,
                legacy::get);
    }

    private InvocationFuture<?> send(TaskOperation operation) {
        return releasedSender == null
                ? invokeOperation(operation)
                : releasedSender.apply(operation);
    }

    /**
     * Invokes one 3.1 operation on the task group owner and returns the original invocation future.
     */
    public InvocationFuture<?> invokeOperation(TaskOperation operation) {
        MemberEndpoint owner = taskOwners.apply(operation.getTaskLocation().getTaskGroupLocation());
        return NodeEngineUtil.sendOperationToMemberNode(
                node, operation, HazelcastClusterMembership.address(owner));
    }
}
