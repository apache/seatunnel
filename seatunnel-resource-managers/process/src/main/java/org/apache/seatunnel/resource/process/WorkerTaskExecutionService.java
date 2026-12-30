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

package org.apache.seatunnel.resource.process;

import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.resource.process.task.TaskOperationRouting;

import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletionStage;

/** The parent exposes the normal worker endpoint while delegating execution to the job JVM. */
@Slf4j
final class WorkerTaskExecutionService extends TaskExecutionService {
    private final ProcessResourceManager resources;

    WorkerTaskExecutionService(SeaTunnelServer server, ProcessResourceManager resources) {
        super(
                server.getClassLoaderService(),
                server.getNodeEngine(),
                server.getEngineContext(),
                server.getEventService());
        this.resources = resources;
    }

    /**
     * Starts the local manager and metric reporting. Only child executors need cooperative task
     * threads.
     */
    @Override
    public void start() {
        resources.init();
        startMetricsReporting();
    }

    /** Claims the exact slot assignment before starting or reusing a child JVM. */
    @Override
    public TaskDeployState deployTask(TaskGroupImmutableInformation group, String slotSequence) {
        try {
            return resources.deploy(group, slotSequence);
        } catch (RuntimeException failure) {
            return TaskDeployState.failed(failure);
        }
    }

    /** Keep coordinator operations on this member and forward only task recipients. */
    @Override
    public void executeOperation(TracingOperation operation) throws Exception {
        TaskLocation target = TaskOperationRouting.workerTarget(operation);
        if (target == null) {
            super.executeOperation(operation);
            return;
        }
        resources.forward(target, operation);
    }

    @Override
    public boolean isGroupActive(TaskGroupLocation group) {
        return resources.isActive(group);
    }

    @Override
    public Serializable probeTaskGroup(TaskGroupLocation group) {
        return resources.probeTaskGroup(group);
    }

    /** Every process deployment has an ID. A location alone cannot identify its owner. */
    @Override
    public void cancelTaskGroup(TaskGroupLocation group, Long executionId) {
        if (executionId == null) {
            log.warn(
                    "Ignoring cancellation without an execution ID for process task group {}",
                    group);
            return;
        }
        resources.cancel(group, executionId);
    }

    /** Acknowledge cleanup only after the matching executor has released its context. */
    @Override
    public CompletionStage<Void> cleanTaskGroupContextAsync(TaskGroupLocation group) {
        return resources.cleanAsync(group);
    }

    /** Forwards the final cleanup acknowledgement after checkpoint callbacks have drained. */
    @Override
    public void notifyCleanTaskGroupContext(TaskGroupLocation group) {
        resources.clean(group);
    }

    /** Order periodic snapshots and the final flush so a late sample cannot undo final counts. */
    @Override
    protected synchronized void updateMetricsContextInImap() {
        super.updateMetricsContextInImap();
    }

    /**
     * The child hands its last sample to this worker before the terminal state. Deliver that sample
     * to the master before it moves the job to history and releases the slot.
     */
    @Override
    public void notifyTaskStatusToMaster(TaskGroupLocation group, TaskExecutionState state) {
        try {
            updateMetricsContextInImap();
        } catch (RuntimeException failure) {
            log.warn(
                    "Could not send final metrics for {} execution {}",
                    group,
                    state.getExecutionId(),
                    failure);
        }
        super.notifyTaskStatusToMaster(group, state);
    }

    /** Builds the worker snapshot from metrics last reported by its child executors. */
    @Override
    protected HashMap<TaskLocation, SeaTunnelMetricsContext> collectLocalMetricsMap() {
        HashMap<TaskLocation, SeaTunnelMetricsContext> metrics = new HashMap<>();
        resources.collectMetrics(metrics);
        return metrics;
    }

    /** Copies the names and metrics together before visiting them outside the allocation lock. */
    @Override
    public void provideDynamicMetrics(
            MetricDescriptor descriptor, MetricsCollectionContext context) {
        MetricDescriptor service =
                descriptor
                        .copy()
                        .withTag(MetricTags.SERVICE, TaskExecutionService.class.getSimpleName());
        Map<TaskLocation, SeaTunnelMetricsContext> metrics = new HashMap<>();
        Map<TaskLocation, String> names = new HashMap<>();
        resources.collectMetrics(metrics, names);
        metrics.forEach(
                (task, value) -> {
                    TaskGroupLocation group = task.getTaskGroupLocation();
                    value.provideDynamicMetrics(
                            service.copy()
                                    .withTag(MetricTags.TASK_GROUP_LOCATION, group.toString())
                                    .withTag(MetricTags.JOB_ID, String.valueOf(task.getJobId()))
                                    .withTag(
                                            MetricTags.PIPELINE_ID,
                                            String.valueOf(task.getPipelineId()))
                                    .withTag(
                                            MetricTags.TASK_GROUP_ID,
                                            String.valueOf(group.getTaskGroupId()))
                                    .withTag(MetricTags.TASK_ID, String.valueOf(task.getTaskID()))
                                    .withTag(MetricTags.TASK_NAME, names.get(task)),
                            context);
                });
    }

    /** Releases child processes before stopping the member's shared execution services. */
    @Override
    public void shutdown() {
        try {
            resources.close();
        } catch (Exception e) {
            log.warn("Failed to release task executors", e);
        } finally {
            super.shutdown();
        }
    }
}
