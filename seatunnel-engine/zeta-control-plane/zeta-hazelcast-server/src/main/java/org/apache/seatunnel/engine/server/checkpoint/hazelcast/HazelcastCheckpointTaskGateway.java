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
import org.apache.seatunnel.engine.server.task.operation.TaskOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.spi.impl.NodeEngine;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/** Sends each command using the operation type, factory ID and arguments supported by 3.1. */
public final class HazelcastCheckpointTaskGateway implements CheckpointTaskGateway {
    private final NodeEngine node;
    private final Function<TaskGroupLocation, MemberEndpoint> taskOwners;

    public HazelcastCheckpointTaskGateway(NodeEngine node, Function<TaskGroupLocation, MemberEndpoint> taskOwners) {
        this.node = node;
        this.taskOwners = taskOwners;
    }

    @Override
    public CompletableFuture<Void> start(TaskLocation task) {
        return send(new NotifyTaskStartOperation(task));
    }

    @Override
    public CompletableFuture<Void> restore(TaskLocation task, List<ActionSubtaskState> states) {
        return send(new NotifyTaskRestoreOperation(task, states));
    }

    @Override
    public CompletableFuture<Void> trigger(TaskLocation task, CheckpointBarrier barrier) {
        return send(new CheckpointBarrierTriggerOperation(barrier, task));
    }

    @Override
    public CompletableFuture<Void> completed(TaskLocation task, long checkpointId) {
        return send(new CheckpointFinishedOperation(task, checkpointId, true));
    }

    @Override
    public CompletableFuture<Void> ended(TaskLocation task, long checkpointId) {
        return send(new CheckpointEndOperation(task, checkpointId, true));
    }

    private CompletableFuture<Void> send(TaskOperation operation) {
        MemberEndpoint owner = taskOwners.apply(operation.getTaskLocation().getTaskGroupLocation());
        return NodeEngineUtil.sendOperationToMemberNode(
                node, operation, HazelcastClusterMembership.address(owner)).thenApply(ignored -> null);
    }
}
