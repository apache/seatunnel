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

package org.apache.seatunnel.engine.server.process;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.process.ProcessGeneration.Deployment;
import org.apache.seatunnel.engine.server.task.operation.ReportMetricsOperation;

import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

/** Accepts execution reports and coordinates periodic and terminal metric delivery. */
@Slf4j
final class ProcessReports {
    private final ProcessBackend backend;
    private final JobProcessMetrics metrics;
    private final NodeEngineImpl node;
    private final Executor executor;

    ProcessReports(
            ProcessBackend backend,
            JobProcessMetrics metrics,
            NodeEngineImpl node,
            Executor executor) {
        this.backend = backend;
        this.metrics = metrics;
        this.node = node;
        this.executor = executor;
    }

    static InvocationBuilder prepareMetrics(
            NodeEngineImpl node, Map<TaskLocation, SeaTunnelMetricsContext> snapshot) {
        return node.getOperationService()
                .createInvocationBuilder(
                        SeaTunnelServer.SERVICE_NAME,
                        new ReportMetricsOperation(snapshot),
                        node.getMasterAddress())
                .setAsync();
    }

    /** Keep status delivery off IPC, lease and exit threads, including after a refused call ID. */
    /**
     * Accept locally before acknowledging the child. No Master invocation runs on an IPC handler.
     */
    void acceptTerminal(JobProcess child, TaskExecutionState state, JobProcessMetrics.Report report)
            throws IOException {
        TaskGroupLocation group = state.getTaskGroupLocation();
        if (group.getJobId() != child.jobId || state.getExecutionId() == null) {
            throw new IOException("Invalid task execution for job " + child.jobId);
        }
        Deployment deployed;
        JobProcessMetrics.Terminal receipt;
        synchronized (backend) {
            deployed = child.groups.get(group);
            if (!backend.isCurrent(child.generation)
                    || deployed == null
                    || !deployed.dispatched
                    || state.getExecutionId() != deployed.executionId
                    || deployed.terminal != null) {
                // A late FAILING, duplicate or superseded terminal must not affect reuse.
                return;
            }
            if (state.getExecutionState() == ExecutionState.FAILING) {
                deployed.failureReason = state.getThrowableMsg();
                return;
            }
            if (!state.getExecutionState().isEndState()) {
                throw new IOException("Unexpected non-terminal status for " + group);
            }
            JobProcessMetrics.Group frozen =
                    metrics.seal(
                            child.liveMetrics,
                            group,
                            deployed.executionId,
                            report,
                            backend::ownsMetricGroup);
            receipt = new JobProcessMetrics.Terminal(deployed.periodic, frozen, report == null);
            deployed.terminal = receipt;
            backend.rememberTerminal(group, deployed);
        }
        deployed.result.thenAccept(
                result -> completeTerminal(child, deployed, state, receipt, result));
    }

    private void completeTerminal(
            JobProcess child,
            Deployment deployed,
            TaskExecutionState state,
            JobProcessMetrics.Terminal receipt,
            TaskDeployState result) {
        TaskGroupLocation group = state.getTaskGroupLocation();
        if (!result.isSuccess()) {
            synchronized (backend) {
                backend.discardTerminal(group, deployed);
                metrics.rollback(child.liveMetrics, group, receipt.sample);
            }
            return;
        }
        metrics.deliver(
                receipt,
                group,
                executor,
                () -> prepareTerminal(child, group, receipt.sample),
                () -> backend.submitTerminal(state));
        try {
            executor.execute(() -> backend.release(child, group, deployed, state));
        } catch (RejectedExecutionException rejected) {
            log.warn("Could not release group {} after terminal receipt", group, rejected);
            child.channel.close();
        }
    }

    private InvocationBuilder prepareTerminal(
            JobProcess child, TaskGroupLocation group, JobProcessMetrics.Group sample) {
        synchronized (backend) {
            JobProcessMetrics.Live live =
                    backend.ownsGeneration(child.generation) ? child.liveMetrics : null;
            if (backend.isStopped() || !metrics.current(live, group, sample)) {
                return null;
            }
        }
        return prepareMetrics(node, sample.snapshot());
    }

    /** Coalesce remote ticks while keeping the local, execution-checked metrics view fresh. */
    void acceptPeriodic(
            JobProcess child,
            JobProcessMetrics.Report report,
            Map<TaskLocation, SeaTunnelMetricsContext> snapshot,
            Map<TaskGroupLocation, Long> executions) {
        JobProcessMetrics.Backup backup;
        synchronized (backend) {
            if (!backend.isCurrent(child.generation)
                    || !metrics.publish(
                            child.liveMetrics,
                            report,
                            backend::ownsMetricGroup,
                            group -> activeSample(child, group, executions) != null)) {
                return;
            }
            backup = child.liveMetrics.reservePeriodic();
        }
        if (backup == null) {
            return;
        }
        backup.logFailure(child.jobId);
        backup.send(
                executor,
                () -> preparePeriodic(child, backup, report, snapshot, executions),
                false);
    }

    private InvocationBuilder preparePeriodic(
            JobProcess child,
            JobProcessMetrics.Backup backup,
            JobProcessMetrics.Report report,
            Map<TaskLocation, SeaTunnelMetricsContext> snapshot,
            Map<TaskGroupLocation, Long> executions) {
        Set<TaskGroupLocation> candidates = report.candidates(snapshot);
        synchronized (backend) {
            if (!backend.isCurrent(child.generation)) {
                return null;
            }
            // Register only actual members. A late transport reply must not clear an
            // earlier unknown outcome for this deployment.
            for (TaskGroupLocation group : candidates) {
                Deployment deployed = activeSample(child, group, executions);
                if (deployed == null
                        || (deployed.periodic != null && deployed.periodic.uncertain())) {
                    report.exclude(group);
                } else {
                    deployed.periodic = backup;
                }
            }
        }
        Map<TaskLocation, SeaTunnelMetricsContext> current = report.forMaster(snapshot);
        return current.isEmpty() ? null : prepareMetrics(node, current);
    }

    private Deployment activeSample(
            JobProcess child, TaskGroupLocation location, Map<TaskGroupLocation, Long> executions) {
        Deployment deployment = child.groups.get(location);
        return deployment != null
                        && deployment.dispatched
                        && deployment.terminal == null
                        && Objects.equals(executions.get(location), deployment.executionId)
                ? deployment
                : null;
    }
}
