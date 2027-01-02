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
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.core.classloader.DefaultClassLoaderService;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.policy.TaskExecutionPolicy;
import org.apache.seatunnel.engine.server.task.SeaTunnelTask;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.resource.process.lease.JobProcessLease;
import org.apache.seatunnel.resource.process.task.message.TaskMetricsReport;

import com.hazelcast.internal.serialization.InternalSerializationService;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Runs local task groups and reports terminal states and metrics to their parent worker. */
@Slf4j
final class ExecutorTaskService extends TaskExecutionService {
    private final InternalSerializationService serializer;
    private final TaskExecutionPolicy policy;
    private final TaskRestoreLimiter stateTransfers;
    private final TaskIpcClient client;
    private final JobProcessLease lease;
    private final Map<TaskGroupLocation, TaskGroupExecution> groups = new ConcurrentHashMap<>();

    ExecutorTaskService(
            SeaTunnelConfig config,
            InternalSerializationService serializer,
            TaskIpcClient client,
            JobProcessLease lease) {
        super(
                config,
                new DefaultClassLoaderService(
                        config.getEngineConfig().isClassloaderCacheMode(), null),
                "job-" + ProcessHandle.current().pid());
        this.serializer = serializer;
        this.stateTransfers =
                new TaskRestoreLimiter(Runtime.getRuntime().maxMemory(), client.maxMessageBytes());
        this.policy =
                new TaskExecutionPolicy(
                        stateTransfers::tryAcquire,
                        lease,
                        client.getStateStores()::acceptsFinalBarrier);
        this.client = client;
        this.lease = lease;
    }

    /**
     * Installs the attempt before starting tasks so even an immediate terminal callback can find
     * its owner. Duplicate deployments share the same local state machine.
     */
    TaskDeployState deploy(TaskGroupImmutableInformation info) {
        TaskGroupLocation group = info.getTaskGroupLocation();
        TaskGroupExecution execution =
                groups.compute(
                        group,
                        (location, current) -> {
                            if (current == null) {
                                lease.executionsChanged();
                                return new TaskGroupExecution(info, this);
                            }
                            if (current.executionId() != info.getExecutionId()) {
                                throw new IllegalStateException(
                                        "Previous execution still owns " + group);
                            }
                            return current;
                        });
        TaskDeployState result = execution.deploy();
        if (!result.isSuccess()) {
            groups.remove(group, execution);
        }
        return result;
    }

    /** Passes cancellation to the state machine only when the attempt still matches. */
    void cancelExecution(TaskGroupLocation group, long executionId) {
        TaskGroupExecution execution = groups.get(group);
        if (execution != null && execution.executionId() == executionId) {
            execution.cancel();
        }
    }

    /**
     * Discards the matching terminal context after the worker has finished checkpoint callbacks.
     */
    void cleanExecution(TaskGroupLocation group, long executionId) {
        groups.computeIfPresent(
                group,
                (location, current) -> {
                    if (current.executionId() == executionId && current.isTerminal()) {
                        notifyCleanTaskGroupContext(location);
                        return null;
                    }
                    return current;
                });
    }

    /** Reuses the pipe serializer for task data without creating a Hazelcast member. */
    @Override
    protected InternalSerializationService getSerializationService() {
        return serializer;
    }

    /** Starts the parent's cleanup deadline even if a failed writer never returns from close. */
    @Override
    protected void onTaskFailure(TaskGroupContext context, Throwable failure) {
        TaskGroupLocation group = context.getTaskGroup().getTaskGroupLocation();
        client.reportFailure(
                context.getExecutionId(),
                new TaskExecutionState(group, ExecutionState.FAILING, failure));
    }

    /**
     * A connector from an old attempt must stop before the parent sees completion. Closing the task
     * also cancels an outstanding restore and releases its heap reservation.
     */
    @Override
    protected void finishStoppedTask(Task task, boolean cooperative, Runnable complete) {
        Thread.interrupted();
        try {
            closeTask(task);
        } finally {
            Thread.interrupted();
            complete.run();
        }
    }

    /** Limit reader snapshots before they allocate buffers. Nested callbacks must stay runnable. */
    @Override
    public void asyncExecuteBarrier(TaskGroupContext context, Task task, Runnable trigger) {
        if (task instanceof SourceSeaTunnelTask) {
            asyncExecuteFunction(context, () -> stateTransfers.runSnapshot(trigger));
        } else {
            super.asyncExecuteBarrier(context, task, trigger);
        }
    }

    /** Release queued reader work immediately, including snapshots blocked on a permit. */
    @Override
    protected boolean interruptAsyncTasksOnCancel() {
        return true;
    }

    /** Creates a task context whose cluster-facing calls use the parent connection. */
    @Override
    protected TaskExecutionContext createExecutionContext(Task task) {
        return new IpcTaskExecutionContext(task, this, client, policy);
    }

    @Override
    public void reportEvent(Event event) {
        client.reportEvent(event);
    }

    /**
     * Accepts at most one terminal transition for the matching attempt before reporting it to the
     * parent.
     */
    @Override
    protected void reportCompletion(long executionId, TaskExecutionState state) {
        TaskGroupExecution execution = groups.get(state.getTaskGroupLocation());
        if (execution == null
                || execution.executionId() != executionId
                || !execution.complete(state.getExecutionState())) {
            return;
        }
        // A retained context only serves callbacks. Discard any preceding active reply.
        lease.executionsChanged();
        client.reportStatus(executionId, state);
    }

    /**
     * Only the completing group belongs in its final report, even if a periodic tick is blocked.
     */
    @Override
    protected void reportFinalMetrics(TaskGroupContext context) {
        TaskMetricsReport report = TaskMetricsReport.empty();
        collectMetrics(context, report);
        if (!report.getMetrics().isEmpty()) {
            client.reportFinalMetrics(report);
        }
    }

    /** Periodic snapshots can be superseded by a final report for the same execution. */
    @Override
    protected void updateMetricsContextInImap() {
        TaskMetricsReport report = TaskMetricsReport.empty();
        forEachTaskGroup((location, context) -> collectMetrics(context, report));
        if (!report.getMetrics().isEmpty()) {
            try {
                client.reportMetrics(report);
            } catch (RuntimeException failure) {
                log.warn(
                        "Could not publish task metrics for {}",
                        report.getExecutions().keySet(),
                        failure);
            }
        }
    }

    private static void collectMetrics(TaskGroupContext context, TaskMetricsReport report) {
        report.getExecutions()
                .put(context.getTaskGroup().getTaskGroupLocation(), context.getExecutionId());
        for (Task task : context.getTaskGroup().getTasks()) {
            if (task instanceof SeaTunnelTask) {
                SeaTunnelTask dataTask = (SeaTunnelTask) task;
                if (dataTask.getMetricsContext() != null) {
                    report.getMetrics()
                            .put(dataTask.getTaskLocation(), dataTask.getMetricsContext());
                    report.getNames()
                            .put(dataTask.getTaskLocation(), task.getClass().getSimpleName());
                }
            }
        }
    }
}
