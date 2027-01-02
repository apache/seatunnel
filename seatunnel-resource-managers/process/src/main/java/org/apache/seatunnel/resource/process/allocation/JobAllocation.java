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

package org.apache.seatunnel.resource.process.allocation;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipStatus;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.lease.WorkerOwnership;
import org.apache.seatunnel.resource.process.task.message.TaskMetricsReport;
import org.apache.seatunnel.resource.process.worker.ipc.TaskIpcAdapter;
import org.apache.seatunnel.resource.process.worker.ipc.TaskIpcListener;
import org.apache.seatunnel.resource.process.worker.lifecycle.TaskExecutorProcess;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * One job on this worker. Its slots and execution attempts outlive individual task threads. The
 * manager owns the launch and process handles. No IPC or callback into the manager runs while
 * holding the job monitor.
 */
@Slf4j
public final class JobAllocation implements TaskIpcListener {
    static final Duration CLEANUP_GRACE = Duration.ofSeconds(30);
    @Getter private final long id;
    @Getter private final int heapMb;
    @Getter private final IpcSettings ipc;

    /**
     * Shared by concurrent deployments. Completed only after the child acknowledges this job's ID,
     * or failed when launch or transport setup fails.
     */
    private final CompletableFuture<TaskIpcAdapter> ready = new CompletableFuture<>();

    /**
     * Launch future published under the manager monitor so retirement can wait for an in-flight OS
     * process.
     */
    @Getter private CompletableFuture<TaskExecutorProcess> request;

    /** Timestamp of the first successful DEPLOY, used to charge launches until a fresh sample. */
    @Getter private volatile long readyAt;

    @Getter private boolean launchApproved;
    @Getter private volatile TaskExecutorProcess process;
    private final int maxSlots;
    private final WorkerOwnership ownership;
    private final TaskGroupReports reports;
    // Number of live task groups per grant. Retained terminal callbacks no longer own a slot.
    private final Map<String, Integer> slots = new HashMap<>();

    /**
     * Latest attempt for each physical task group. FINISHED attempts can receive checkpoint
     * callbacks after their slot has been returned.
     */
    private final Map<TaskGroupLocation, TaskGroupDeployment> groups = new HashMap<>();

    private boolean retiring;
    private String cleanupTimeout;

    public JobAllocation(
            long id,
            int maxSlots,
            TaskGroupReports reports,
            WorkerOwnership ownership,
            int heapMb,
            IpcSettings ipc) {
        this.heapMb = heapMb;
        this.ipc = ipc;
        this.ownership = ownership;
        this.id = id;
        this.maxSlots = maxSlots;
        this.reports = reports;
    }

    /** The manager publishes the shared launch under its allocation lock before releasing it. */
    public void requestLaunch(CompletableFuture<TaskExecutorProcess> launch) {
        if (request != null) {
            throw new IllegalStateException("Duplicate launch for job " + id);
        }
        request = launch;
    }

    /** Charge this start against subsequent pre-fork checks under the same manager lock. */
    public void markLaunchApproved() {
        launchApproved = true;
    }

    /** Attach the OS handle before the handshake so an early exit can be attributed to this job. */
    public void attach(TaskExecutorProcess worker) {
        process = worker;
    }

    /** Publish the channel only after the executor has acknowledged the job ID. */
    public boolean connected(TaskIpcAdapter adapter) {
        return ready.complete(adapter);
    }

    /** Wait outside the manager lock for the first deployment to finish the handshake. */
    public TaskIpcAdapter awaitReady() {
        return ready.join();
    }

    /**
     * Checks the per-job slot limit and process liveness without consuming another worker-wide
     * reservation.
     */
    public synchronized boolean canReserve() {
        return !retiring
                && (maxSlots == 0 || slots.size() < maxSlots)
                && (process == null || process.getProcess().isAlive());
    }

    /**
     * Binds a fresh assignment token to this job. Duplicate tokens never increase its slot count.
     */
    public synchronized boolean reserveSlot(String sequence) {
        return canReserve() && slots.putIfAbsent(sequence, 0) == null;
    }

    /**
     * Removes the exact assignment and checks whether the process can be reclaimed.
     *
     * @param sequence token of the assignment being returned
     * @return whether the manager must release the process, including when a running task loses its
     *     slot
     */
    public synchronized boolean releaseSlot(String sequence) {
        Integer live = slots.remove(sequence);
        return live != null && beginRetirement(live > 0);
    }

    /** FINISHED groups must remain reachable for late checkpoint callbacks until cleanup. */
    private boolean beginRetirement(boolean force) {
        if (!force) {
            if (!slots.isEmpty()) {
                return false;
            }
            if (!retiring && groups.values().stream().anyMatch(group -> group.retained)) {
                return false;
            }
        }
        retiring = true;
        return true;
    }

    @Override
    public synchronized boolean isCurrent() {
        return !retiring;
    }

    public synchronized boolean owns(TaskGroupLocation group) {
        return !retiring && groups.containsKey(group);
    }

    public synchronized boolean isActive(TaskGroupLocation group) {
        TaskGroupDeployment deployment = groups.get(group);
        return deployment != null && !deployment.terminal;
    }

    /**
     * Reserves a physical execution before starting process I/O.
     *
     * @param attempt proposed task group, execution ID and assignment
     * @return the proposed attempt or the original one for a duplicate delivery
     * @throws IllegalStateException if the reservation expired or the group has a conflicting
     *     attempt
     */
    public synchronized TaskGroupDeployment claim(TaskGroupDeployment attempt) {
        if (retiring || attempt.group.getJobId() != id || !slots.containsKey(attempt.sequence)) {
            throw new IllegalStateException("Expired slot for " + attempt.group);
        }
        // Master takeover can replay DEPLOYING after the local context was already cleaned.
        TaskGroupDeployment pending = reports.pending(attempt.group);
        if (pending != null && pending.id == attempt.id) {
            if (!pending.sequence.equals(attempt.sequence)) {
                throw new IllegalStateException("Another grant owns " + attempt.group);
            }
            return pending;
        }
        TaskGroupDeployment existing = groups.get(attempt.group);
        if (existing != null) {
            if (existing.id == attempt.id && existing.sequence.equals(attempt.sequence)) {
                return existing;
            }
            if (!existing.terminal || existing.id == attempt.id) {
                throw new IllegalStateException("Conflicting execution for " + attempt.group);
            }
        }
        reports.supersede(attempt.group);
        groups.put(attempt.group, attempt);
        slots.computeIfPresent(attempt.sequence, (sequence, count) -> count + 1);
        return attempt;
    }

    /**
     * Revalidate the exact grant after jar resolution. Master I/O is outside the job monitor. A
     * revoked grant must never reach the child even during the first write window.
     */
    public void authorize(TaskGroupDeployment attempt) {
        validate(attempt);
        if (!ownership.authorize(attempt.claim)) {
            throw new IllegalStateException("Unconfirmed slot ownership for " + attempt.group);
        }
        synchronized (this) {
            validate(attempt);
            attempt.dispatched = true;
        }
    }

    /**
     * Confirms all live attempts against the master. Retry a changed batch without advancing the
     * lease deadline. Retained checkpoint contexts require at least one surviving grant only when
     * there is no active task left in this JVM.
     */
    @Override
    public boolean renewOwnership() {
        Map<OwnershipClaim, TaskGroupDeployment> claims = new HashMap<>();
        boolean retained;
        synchronized (this) {
            if (retiring) {
                return false;
            }
            for (TaskGroupDeployment attempt : groups.values()) {
                if (attempt.dispatched && !attempt.terminal) {
                    if (attempt.cleanupExpired(System.nanoTime())) {
                        cleanupTimeout = attempt.cleanupTimeoutMessage();
                        log.warn(
                                "Revoking executor lease after cleanup timeout for {} execution {}",
                                attempt.group,
                                attempt.id);
                        retiring = true;
                        return false;
                    }
                    if (!slots.containsKey(attempt.sequence)) {
                        return false;
                    }
                    claims.put(attempt.claim, attempt);
                }
            }
            retained = claims.isEmpty();
            if (retained) {
                for (TaskGroupDeployment attempt : groups.values()) {
                    if (attempt.retained) {
                        claims.put(attempt.claim.forCallback(), attempt);
                    }
                }
            }
            // The child also checks in during bootstrap, before the first dispatch.
            if (claims.isEmpty()) {
                return true;
            }
        }
        Map<OwnershipClaim, Byte> statuses = ownership.renew(claims.keySet());
        synchronized (this) {
            if (retiring) {
                return false;
            }
            boolean changed = false;
            boolean retry = false;
            boolean callbackOwned = false;
            int checked = 0;
            for (TaskGroupDeployment attempt : groups.values()) {
                boolean active = attempt.dispatched && !attempt.terminal;
                if (!active && !(retained && attempt.retained)) {
                    continue;
                }
                OwnershipClaim claim = active ? attempt.claim : attempt.claim.forCallback();
                if (claims.get(claim) != attempt) {
                    // This JVM gained a new execution or switched back from callback-only mode.
                    changed = true;
                    continue;
                }
                checked++;
                byte status = statuses.getOrDefault(claim, OwnershipStatus.RETRYABLE);
                if (active && status == OwnershipStatus.REVOKED) {
                    return false;
                }
                callbackOwned |= !active && status == OwnershipStatus.OWNED;
                retry |= status == OwnershipStatus.RETRYABLE;
            }
            // A callback reply cannot retire or authorize a replacement, even when the original
            // batch still contains other valid grants. The watchdog retains its original deadline.
            if (changed || checked != claims.size() || (retry && !callbackOwned)) {
                throw new IllegalStateException("Pending ownership confirmation for job " + id);
            }
            return !retained || callbackOwned;
        }
    }

    /** Checks the original slot and attempt again after waiting for startup and resolving jars. */
    synchronized void validate(TaskGroupDeployment attempt) {
        if (retiring
                || attempt.cancelled
                || groups.get(attempt.group) != attempt
                || !slots.containsKey(attempt.sequence)) {
            throw new IllegalStateException(
                    "Deployment cancelled or slot released for " + attempt.group);
        }
    }

    /** Removes a failed attempt by identity before publishing its result to duplicate callers. */
    public void complete(TaskGroupDeployment attempt, TaskDeployState result) {
        if (result.isSuccess() && readyAt == 0) {
            readyAt = System.nanoTime();
        }
        if (!result.isSuccess()) {
            synchronized (this) {
                if (groups.remove(attempt.group, attempt) && !attempt.terminal) {
                    detach(attempt);
                }
            }
        }
        attempt.result.complete(result);
    }

    /**
     * Orders cancellation after deployment. The deadline captures the original attempt, so an old
     * timeout cannot retire a replacement.
     *
     * @param group task group selected by the master
     * @param executionId deployment selected before sending the cancellation
     * @param timeout action that releases an unresponsive executor outside the job monitor
     */
    public synchronized void cancel(TaskGroupLocation group, long executionId, Runnable timeout) {
        TaskGroupDeployment deployment = groups.get(group);
        if (retiring
                || deployment == null
                || deployment.id != executionId
                || deployment.terminal
                || deployment.cancelled) {
            return;
        }
        deployment.cancelled = true;
        Runnable expire =
                () -> {
                    synchronized (this) {
                        if (retiring || groups.get(group) != deployment || deployment.terminal) {
                            return;
                        }
                        retiring = true;
                    }
                    timeout.run();
                };
        deployment.result.thenAcceptAsync(
                result -> {
                    if (result.isSuccess()) {
                        try {
                            ready.join().cancel(group, deployment.id);
                        } catch (RuntimeException failure) {
                            log.warn("Cancellation failed for {}", group, failure);
                            expire.run();
                        }
                    }
                },
                CompletableFuture.EXECUTOR);
        CompletableFuture.delayedExecutor(
                        CLEANUP_GRACE.toMillis(), TimeUnit.MILLISECONDS, CompletableFuture.EXECUTOR)
                .execute(expire);
    }

    /**
     * Acknowledges cleanup outside the job monitor and removes only the attempt that was
     * acknowledged.
     *
     * @param group terminal task group
     * @return whether the manager can release the executor after cleanup
     */
    public boolean clean(TaskGroupLocation group) {
        TaskGroupDeployment deployment;
        synchronized (this) {
            deployment = groups.get(group);
            if (retiring || deployment == null || !deployment.terminal) {
                return false;
            }
        }
        ready.join().clean(group, deployment.id);
        synchronized (this) {
            return !retiring && groups.remove(group, deployment) && beginRetirement(false);
        }
    }

    /** Rejects subsequent callbacks and wakes deployments still waiting for the handshake. */
    public synchronized void shutdown() {
        retiring = true;
        ready.cancel(false);
    }

    /**
     * Fails unfinished groups, preserving the cancellation outcome of an interrupted attempt.
     *
     * @param cause observed exit or launch failure
     * @return whether every slot was returned and the manager can forget this allocation
     */
    public synchronized boolean exited(Throwable cause) {
        retiring = true;
        ready.completeExceptionally(cause);
        // Terminal reports race at the master. A sibling may reach it before the failed writer,
        // so include the reason for revoking this JVM's lease in every affected failure.
        String processFailure = cause.getMessage();
        if (cleanupTimeout != null) {
            processFailure = cleanupTimeout + " (" + processFailure + ")";
        }
        for (TaskGroupDeployment deployment : groups.values()) {
            if (deployment.terminal) {
                continue;
            }
            ExecutionState state = ExecutionState.FAILED;
            String message = deployment.exitMessage(processFailure);
            if (deployment.cancelled) {
                state = ExecutionState.CANCELED;
                message = deployment.exitMessage(cause.getMessage());
            }
            notifyTerminal(deployment, new TaskExecutionState(deployment.group, state, message));
        }
        return slots.isEmpty();
    }

    /** Ignores late reports from retired processes and superseded execution IDs. */
    @Override
    public synchronized void onStatus(long executionId, TaskExecutionState state) {
        TaskGroupDeployment deployment = groups.get(state.getTaskGroupLocation());
        if (!retiring
                && deployment != null
                && deployment.id == executionId
                && !deployment.terminal) {
            if (state.getExecutionState() == ExecutionState.FAILING) {
                deployment.beginCleanup(state.getThrowableMsg(), System.nanoTime());
            } else if (state.getExecutionState().isEndState()) {
                notifyTerminal(deployment, state);
            }
        }
    }

    /**
     * Publishes the first terminal report only after deployment succeeds. The master handles a
     * failed deployment through its original deployment response.
     */
    private void notifyTerminal(TaskGroupDeployment deployment, TaskExecutionState state) {
        detach(deployment);
        deployment.terminal = true;
        deployment.retained = state.getExecutionState() == ExecutionState.FINISHED;
        reports.publish(deployment, state);
    }

    /** A revoked grant may already be absent when its exit report arrives. */
    private void detach(TaskGroupDeployment attempt) {
        slots.computeIfPresent(attempt.sequence, (sequence, count) -> count - 1);
    }

    /** Keeps only samples that still match a live execution when the report arrives. */
    @Override
    public synchronized void onMetrics(TaskMetricsReport report, boolean terminal) {
        if (retiring) {
            return;
        }
        report.getMetrics()
                .forEach(
                        (location, value) -> {
                            TaskGroupLocation group = location.getTaskGroupLocation();
                            TaskGroupDeployment deployment = groups.get(group);
                            Long executionId = report.getExecutions().get(group);
                            if (deployment != null
                                    && !deployment.terminal
                                    && !deployment.finalMetricsReceived
                                    && executionId != null
                                    && executionId == deployment.id) {
                                deployment.metrics.put(location, value);
                                deployment.names.put(location, report.getNames().get(location));
                            }
                        });
        // Seal only after recording every task in this group. An earlier tick may still arrive.
        if (terminal) {
            report.getExecutions()
                    .forEach(
                            (group, executionId) -> {
                                TaskGroupDeployment deployment = groups.get(group);
                                if (deployment != null
                                        && executionId != null
                                        && deployment.id == executionId) {
                                    deployment.finalMetricsReceived = true;
                                }
                            });
        }
    }

    public synchronized void collectMetrics(Map<TaskLocation, SeaTunnelMetricsContext> metrics) {
        groups.values().forEach(group -> metrics.putAll(group.metrics));
    }

    public synchronized void collectMetrics(
            Map<TaskLocation, SeaTunnelMetricsContext> metrics, Map<TaskLocation, String> names) {
        collectMetrics(metrics);
        groups.values().forEach(group -> names.putAll(group.names));
    }
}
