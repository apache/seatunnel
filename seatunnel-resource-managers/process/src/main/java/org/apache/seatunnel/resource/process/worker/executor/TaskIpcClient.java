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

package org.apache.seatunnel.resource.process.worker.executor;

import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.gateway.TaskOperationGateway;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.engine.server.task.operation.source.LastCheckpointNotifyOperation;
import org.apache.seatunnel.resource.process.ipc.JobProcessChannel;
import org.apache.seatunnel.resource.process.ipc.rpc.IpcBusyException;
import org.apache.seatunnel.resource.process.task.TaskCommands;
import org.apache.seatunnel.resource.process.task.message.OperationCall;
import org.apache.seatunnel.resource.process.task.message.TaskMetricsReport;
import org.apache.seatunnel.resource.process.task.message.TaskStatusReport;

import com.hazelcast.cluster.Address;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.CompletionException;

/**
 * Child-side gateway to services owned by the registered worker.
 *
 * <p>All task groups in the child share the same connection and job-scoped state proxies. Task code
 * accesses the worker through this gateway without creating a cluster member.
 */
@Slf4j
final class TaskIpcClient implements TaskOperationGateway {
    private final JobProcessChannel channel;
    private final EngineStateStores stores;

    public TaskIpcClient(JobProcessChannel channel) {
        this.channel = channel;
        this.stores = new TaskStateStores(channel);
    }

    /** Installs the child's command handlers before lease renewal and task execution begin. */
    public void start(TaskExecutorEndpoint executor) {
        channel.start(new TaskExecutorChannelInitializer(executor));
    }

    /**
     * Requests a lease renewal on the dedicated lane.
     *
     * @return whether the parent member is still running
     */
    public CompletableFuture<Boolean> renewLease() {
        return channel.request(TaskCommands.LEASE);
    }

    /** Asks the parent for the authoritative completion status of a task group. */
    public boolean taskIsEnded(TaskGroupLocation group) {
        return channel.request(TaskCommands.ENDED, group).join();
    }

    /** Returns the job-scoped proxy for state exposed to task code. */
    public EngineStateStores getStateStores() {
        return stores;
    }

    /** Fetches a task's last metric snapshot from the parent during restoration. */
    public SeaTunnelMetricsContext restoreMetrics(TaskLocation task) {
        return channel.request(TaskCommands.METRICS, task).join();
    }

    /** Delivers a connector or task event through the parent member's event service. */
    public void reportEvent(Event event) {
        channel.request(TaskCommands.EVENT, event).join();
    }

    /**
     * Signals cleanup without blocking the failing task. Loss of this signal must fence the JVM.
     */
    void reportFailure(long executionId, TaskExecutionState state) {
        try {
            channel.request(TaskCommands.STATUS, new TaskStatusReport(executionId, state))
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure != null) {
                                    log.warn(
                                            "Cannot report cleanup of execution {}",
                                            executionId,
                                            failure);
                                    channel.close();
                                }
                            });
        } catch (RuntimeException failure) {
            log.warn("Cannot send cleanup of execution {}", executionId, failure);
            channel.close();
        }
    }

    /**
     * Reports a terminal execution exactly once from the task service. An unacknowledged terminal
     * report invalidates the connection so the watch can reconcile the missing outcome.
     */
    public void reportStatus(long executionId, TaskExecutionState state) {
        try {
            channel.request(TaskCommands.STATUS, new TaskStatusReport(executionId, state)).join();
        } catch (RuntimeException lost) {
            // An unacknowledged terminal event would strand the task group in the parent.
            channel.close();
            throw lost;
        }
    }

    /**
     * Publishes task metrics together with their names and the execution IDs observed in the same
     * pass.
     */
    void reportMetrics(TaskMetricsReport report) {
        channel.request(TaskCommands.REPORT, report).join();
    }

    /** Use reserved capacity so an occupied lifecycle window cannot delay completion. */
    void reportFinalMetrics(TaskMetricsReport report) {
        channel.request(TaskCommands.FINAL_METRICS, report).join();
    }

    /**
     * Forwards an operation through the parent member.
     *
     * <p>Checkpoint acknowledgements use the checkpoint lane. A final checkpoint notification must
     * be delivered before the task enters PREPARE_CLOSE. Only explicit BUSY replies permit a retry
     * because the peer has not yet run the handler.
     *
     * @param operation master operation produced by the local task
     * @param <ResponseT> original response type
     * @return future for the original response
     */
    @Override
    public <ResponseT> CompletableFuture<ResponseT> sendToMaster(TracingOperation operation) {
        if (operation instanceof TaskAcknowledgeOperation
                || operation instanceof CheckpointErrorReportOperation) {
            return operationResponse(channel.request(TaskCommands.CHECKPOINT_MASTER, operation));
        }
        if (!(operation instanceof LastCheckpointNotifyOperation)) {
            return operationResponse(channel.request(TaskCommands.MASTER, operation));
        }
        // A child must confirm delivery before entering PREPARE_CLOSE. Only a BUSY reply
        // guarantees the handler never started. Timeouts and application errors cannot be retried.
        for (int attempt = 0; ; attempt++) {
            CompletableFuture<ResponseT> reply =
                    operationResponse(channel.request(TaskCommands.MASTER, operation));
            try {
                reply.join();
                return reply;
            } catch (CompletionException failure) {
                if (!(failure.getCause() instanceof IpcBusyException) || attempt >= 3) {
                    throw failure;
                }
                try {
                    Thread.sleep(50L * (attempt + 1));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new CompletionException(interrupted);
                }
            }
        }
    }

    /**
     * Routes a task operation through the registered parent, including recipients on that same
     * member.
     *
     * @param operation task operation
     * @param address destination member
     * @param <ResponseT> original response type
     * @return future for the peer's response
     */
    @Override
    public <ResponseT> CompletableFuture<ResponseT> sendToMember(
            TracingOperation operation, Address address) {
        return operationResponse(
                channel.request(TaskCommands.MEMBER, new OperationCall(operation, address)));
    }

    /**
     * Hazelcast operations determine the result type at runtime. Keep this conversion at the
     * existing task API boundary so all other command results remain statically checked.
     */
    @SuppressWarnings("unchecked")
    private static <ResponseT> CompletableFuture<ResponseT> operationResponse(
            CompletableFuture<Object> response) {
        return response.thenApply(value -> (ResponseT) value);
    }
}
