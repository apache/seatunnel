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

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.common.exception.JobRestoreInProgressException;
import org.apache.seatunnel.engine.common.exception.MissingJobException;
import org.apache.seatunnel.engine.common.exception.RestoringJobException;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.rpc.WorkerExecutionGateway;
import org.apache.seatunnel.engine.server.task.operation.NotifyTaskStatusOperation;
import org.apache.seatunnel.engine.server.task.operation.ReportMetricsOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.NodeState;
import com.hazelcast.spi.impl.InternalCompletableFuture;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Future;

/** Worker reporting on the existing member connection, retaining 3.1 operation IDs and futures. */
public final class HazelcastWorkerExecutionGateway implements WorkerExecutionGateway {
    private final NodeEngineImpl node;
    private final Address pinnedCoordinator;

    /**
     * Attaches to an existing worker.
     *
     * @param node local worker node whose coordinator is resolved at each publication
     */
    public HazelcastWorkerExecutionGateway(NodeEngineImpl node) {
        this(node, null);
    }

    private HazelcastWorkerExecutionGateway(NodeEngineImpl node, Address pinnedCoordinator) {
        this.node = node;
        this.pinnedCoordinator = pinnedCoordinator;
    }

    HazelcastWorkerExecutionGateway forCoordinator(MemberEndpoint coordinator) {
        return new HazelcastWorkerExecutionGateway(
                node, HazelcastMemberEndpoints.toAddress(coordinator));
    }

    @Override
    public String instanceName() {
        return node.getHazelcastInstance().getName();
    }

    @Override
    public boolean isActive() {
        return node.getNode().getState() == NodeState.ACTIVE;
    }

    @Override
    public Future<?> reportState(TaskGroupLocation group, TaskExecutionState state) {
        CompletableFuture<Object> result = new CompletableFuture<>();
        send(new NotifyTaskStatusOperation(group, state))
                .whenComplete(
                        (value, failure) -> {
                            if (failure == null) {
                                result.complete(value);
                                return;
                            }
                            Throwable cause =
                                    failure instanceof CompletionException
                                                    && failure.getCause() != null
                                            ? failure.getCause()
                                            : failure;
                            if (cause instanceof JobNotFoundException) {
                                cause = new MissingJobException(cause.getMessage(), cause);
                            } else if (cause instanceof JobRestoreInProgressException) {
                                cause = new RestoringJobException(cause.getMessage(), cause);
                            }
                            result.completeExceptionally(cause);
                        });
        return result;
    }

    @Override
    public Future<?> reportMetrics(Map<TaskLocation, SeaTunnelMetricsContext> metrics) {
        return send(new ReportMetricsOperation(metrics));
    }

    private InternalCompletableFuture<?> send(Operation operation) {
        return node.getOperationService()
                .createInvocationBuilder(
                        EngineMember.SERVICE_NAME,
                        operation,
                        pinnedCoordinator != null
                                ? pinnedCoordinator
                                : NodeEngineUtil.requireCoordinator(node))
                .invoke();
    }
}
