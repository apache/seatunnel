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
import com.hazelcast.spi.impl.operationservice.Operation;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.Supplier;

/** Sends each command using the operation type, factory ID and arguments supported by 3.1. */
public final class HazelcastCheckpointTaskGateway implements CheckpointTaskGateway {
    private final NodeEngine node;
    private final Function<TaskGroupLocation, MemberEndpoint> taskOwners;

    private final boolean legacyOnly;

    public HazelcastCheckpointTaskGateway(
            NodeEngine node, Function<TaskGroupLocation, MemberEndpoint> taskOwners) {
        this(node, taskOwners, false);
    }

    private HazelcastCheckpointTaskGateway(
            NodeEngine node,
            Function<TaskGroupLocation, MemberEndpoint> taskOwners,
            boolean legacyOnly) {
        this.node = node;
        this.taskOwners = taskOwners;
        this.legacyOnly = legacyOnly;
    }

    /** Uses original invocation futures for callers linked to the 3.1 Java return descriptors. */
    public CheckpointTaskGateway legacyProtocol() {
        return legacyOnly ? this : new HazelcastCheckpointTaskGateway(node, taskOwners, true);
    }

    @Override
    public CompletableFuture<?> start(TaskLocation task) {
        return sendCommand(Command.START_TASK, task, 0, () -> new NotifyTaskStartOperation(task));
    }

    @Override
    public CompletableFuture<?> restore(TaskLocation task, List<ActionSubtaskState> states) {
        return send(new NotifyTaskRestoreOperation(task, states));
    }

    @Override
    public CompletableFuture<?> trigger(TaskLocation task, CheckpointBarrier barrier) {
        return send(new CheckpointBarrierTriggerOperation(barrier, task));
    }

    @Override
    public CompletableFuture<?> completed(TaskLocation task, long checkpointId) {
        return sendCommand(
                Command.CHECKPOINT_COMPLETE,
                task,
                checkpointId,
                () -> new CheckpointFinishedOperation(task, checkpointId, true));
    }

    @Override
    public CompletableFuture<?> ended(TaskLocation task, long checkpointId) {
        return sendCommand(
                Command.CHECKPOINT_END,
                task,
                checkpointId,
                () -> new CheckpointEndOperation(task, checkpointId, true));
    }

    private CompletableFuture<?> sendCommand(
            Command command, TaskLocation task, long argument, Supplier<Operation> legacy) {
        MemberEndpoint owner = taskOwners.apply(task.getTaskGroupLocation());
        return HazelcastTaskCommands.send(
                node,
                HazelcastClusterMembership.address(owner),
                legacyOnly,
                command,
                task,
                argument,
                legacy);
    }

    private CompletableFuture<?> send(TaskOperation operation) {
        MemberEndpoint owner = taskOwners.apply(operation.getTaskLocation().getTaskGroupLocation());
        return NodeEngineUtil.sendOperationToMemberNode(
                node, operation, HazelcastClusterMembership.address(owner));
    }
}
