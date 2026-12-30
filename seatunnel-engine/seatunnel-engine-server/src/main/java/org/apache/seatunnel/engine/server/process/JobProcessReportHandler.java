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

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.process.JobProcessGeneration.Deployment;
import org.apache.seatunnel.engine.server.task.operation.ReportMetricsOperation;

import com.hazelcast.core.HazelcastOverloadException;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/** Accepts execution reports and coordinates periodic and terminal metric delivery. */
@Slf4j
final class JobProcessReportHandler {
    private final JobProcessBackend backend;
    private final JobProcessMetrics metrics;
    private final NodeEngineImpl node;
    private final Executor executor;
    private final TaskExecutionService owner;
    // Reserve before starting work. A slow Master can delay a new deployment but cannot force
    // an already running child to drop its terminal. Guarded by the backend registry lock.
    private final Map<TaskGroupLocation, Map<Long, Deployment>> outstanding = new HashMap<>();
    private int reserved;

    // The Worker reporter can block until a new Master is elected. Bound submissions to
    // that synchronous API, independently of the number of reserved terminal receipts.
    static final int MAX_REPORT_CALLS = 8;
    private final Semaphore reportCalls = new Semaphore(MAX_REPORT_CALLS);

    JobProcessReportHandler(
            JobProcessBackend backend,
            JobProcessMetrics metrics,
            TaskExecutionService owner,
            Executor executor) {
        this.backend = backend;
        this.metrics = metrics;
        this.owner = owner;
        this.node = owner.getNodeEngine();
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

    boolean reserve(TaskGroupLocation location, Deployment deployment) {
        if (reserved >= JobProcessMetrics.MAX_RETAINED_GROUPS) {
            return false;
        }
        Map<Long, Deployment> attempts =
                outstanding.computeIfAbsent(location, key -> new LinkedHashMap<>());
        if (attempts.putIfAbsent(deployment.executionId, deployment) != null) {
            return false;
        }
        reserved++;
        return true;
    }

    Deployment pending(TaskGroupLocation group, Long expected) {
        Map<Long, Deployment> attempts = outstanding.get(group);
        if (attempts == null) {
            return null;
        }
        if (expected != null) {
            Deployment attempt = attempts.get(expected);
            return attempt != null && attempt.reporting ? attempt : null;
        }
        Deployment latest = null;
        for (Deployment attempt : attempts.values()) {
            if (attempt.reporting) {
                latest = attempt;
            }
        }
        return latest;
    }

    void forget(TaskGroupLocation group, Deployment deployment) {
        Map<Long, Deployment> attempts = outstanding.get(group);
        if (attempts != null && attempts.remove(deployment.executionId, deployment)) {
            reserved--;
            if (attempts.isEmpty()) {
                outstanding.remove(group);
            }
        }
    }

    void clear() {
        outstanding.clear();
        reserved = 0;
    }

    /**
     * The Worker reporter resolves the current Master. Remove only the exact execution whose
     * delivery completed. Submission and backoff never occupy an IPC or exit thread.
     */
    void submitTerminal(TaskExecutionState state) {
        TaskGroupLocation group = state.getTaskGroupLocation();
        synchronized (backend) {
            if (backend.isStopped()) {
                return;
            }
        }
        if (!reportCalls.tryAcquire()) {
            deferSubmission(state);
            return;
        }
        try {
            executor.execute(
                    () -> {
                        try {
                            owner.notifyTaskStatusToMaster(group, state);
                            synchronized (backend) {
                                Map<Long, Deployment> attempts = outstanding.get(group);
                                Deployment delivered =
                                        attempts == null
                                                ? null
                                                : attempts.get(state.getExecutionId());
                                if (delivered != null) {
                                    forget(group, delivered);
                                }
                            }
                        } catch (HazelcastOverloadException | RejectedExecutionException rejected) {
                            // Only a refused handoff is resubmitted here. The Worker reporter
                            // owns every RPC outcome, including a lost acknowledgement.
                            log.warn("Worker reporter refused terminal for {}", group, rejected);
                            deferSubmission(state);
                        } finally {
                            reportCalls.release();
                        }
                    });
        } catch (RejectedExecutionException rejected) {
            reportCalls.release();
            log.warn("Worker executor rejected terminal submission for {}", group, rejected);
            deferSubmission(state);
        }
    }

    private void deferSubmission(TaskExecutionState state) {
        CompletableFuture.delayedExecutor(1, TimeUnit.SECONDS).execute(() -> submitTerminal(state));
    }

    /**
     * The child could encode only its original execution outcome. Never infer a checkpoint or
     * external commit decision from a failed sample. Keep the last good sample explicitly
     * non-final.
     */
    void acceptEncodingFailure(JobProcess child, TaskExecutionState original, String reason)
            throws IOException {
        if (reason == null || reason.isEmpty() || reason.length() > 128) {
            throw new IOException("Invalid terminal encoding failure for job " + child.jobId);
        }
        log.error(
                "Terminal handoff failed for {} execution {} in {}: {}",
                original.getTaskGroupLocation(),
                original.getExecutionId(),
                child.generation.session,
                reason);
        acceptTerminal(child, original, null, reason);
    }

    /**
     * Accept locally before acknowledging the child. No Master invocation runs on an IPC handler.
     */
    void acceptTerminal(JobProcess child, TaskExecutionState state, JobProcessMetrics.Report report)
            throws IOException {
        acceptTerminal(child, state, report, null);
    }

    private void acceptTerminal(
            JobProcess child,
            TaskExecutionState state,
            JobProcessMetrics.Report report,
            String encodingFailure)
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
            receipt =
                    new JobProcessMetrics.Terminal(
                            deployed.periodic, frozen, report == null, encodingFailure);
            deployed.terminal = receipt;
            deployed.reporting = true;
        }
        deployed.result.thenRun(() -> completeTerminal(child, deployed, state, receipt));
    }

    private void completeTerminal(
            JobProcess child,
            Deployment deployed,
            TaskExecutionState state,
            JobProcessMetrics.Terminal receipt) {
        TaskGroupLocation group = state.getTaskGroupLocation();
        metrics.deliver(
                receipt,
                group,
                executor,
                () -> prepareTerminal(child, group, receipt.sample),
                () -> submitTerminal(state));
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
