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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated;

import org.apache.seatunnel.engine.common.config.server.DedicatedWorkerConfig;
import org.apache.seatunnel.engine.common.config.server.ResolvedWorkerPlan;
import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.AbstractResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.NoEnoughResourceException;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDriver;
import org.apache.seatunnel.engine.server.resourcemanager.WorkerGroup;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceIDRetrievable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

/**
 * Prepares and owns the dedicated workers of one job.
 *
 * <p>This is the job-side "prepare resources" phase: resolve the worker specification and count
 * from the slots the job needs, reserve host capacity for every worker in the cluster-wide {@link
 * DedicatedHostAllocator}, launch each worker on its reserved host through a {@link
 * HostAwareResourceManagerDriver}, and reuse {@link WorkerGroup} for registration waiting, failure
 * reporting and release.
 *
 * <p>A job owns one instance. {@link #prepare} is called once before the job schedules tasks;
 * {@link #stop()} releases the workers and every reservation, and {@link #close()} additionally
 * closes the driver. Reservations are released even when startup fails, so a failed job cannot leak
 * host capacity.
 *
 * <p>This component is independent of the control-plane implementation. Until the new control plane
 * provides worker registration and the process driver, it is exercised with test drivers.
 */
public final class DedicatedWorkerResources<WorkerType extends ResourceIDRetrievable>
        implements AutoCloseable {

    /**
     * Claims workers that are already running for this job.
     *
     * <p>Used after a coordinator change, when the new coordinator's driver has no record of the
     * children the previous one launched. The callback claims them through the driver and reports
     * how many are already live, so the group launches only the rest.
     */
    @FunctionalInterface
    public interface ExistingWorkerClaim<WorkerType extends ResourceIDRetrievable> {

        /**
         * Claims the running workers of the job.
         *
         * @param driver fresh driver instance for this job
         * @param expectedWorkers persisted worker count
         * @param specification persisted worker specification
         * @return number of workers that are already live and owned by the driver
         */
        int claim(
                ResourceManagerDriver<WorkerType> driver,
                int expectedWorkers,
                WorkerSpecification specification);
    }

    private static final String CLOSE_DIAGNOSTICS =
            "Dedicated job stopped before its workers were released";

    private final long jobId;
    private final DedicatedWorkerConfig config;
    private final DedicatedHostAllocator allocator;
    private final ResourceManagerDriverFactory<WorkerType> driverFactory;
    private final Supplier<String> masterAddress;
    private final IntSupplier registeredWorkerCount;
    private final DedicatedWorkerWaitQueue waitQueue = new DedicatedWorkerWaitQueue();

    private volatile ResolvedWorkerPlan plan;
    private volatile WorkerGroup<WorkerType> group;
    private volatile DedicatedWorkerRecovery<WorkerType> recovery;

    /**
     * Creates the resource lifecycle for one job.
     *
     * @param jobId positive job id used as the placement-ledger owner
     * @param config cluster defaults and limits for dedicated workers
     * @param allocator cluster-wide host-capacity ledger shared by all jobs
     * @param driverFactory creates the platform driver owned by this job
     * @param masterAddress supplies the current master endpoint reported to the driver
     * @param registeredWorkerCount reports how many of this job's workers have registered
     */
    public DedicatedWorkerResources(
            long jobId,
            DedicatedWorkerConfig config,
            DedicatedHostAllocator allocator,
            ResourceManagerDriverFactory<WorkerType> driverFactory,
            Supplier<String> masterAddress,
            IntSupplier registeredWorkerCount) {
        if (jobId <= 0) {
            throw new IllegalArgumentException("jobId must be positive");
        }
        this.jobId = jobId;
        this.config = Objects.requireNonNull(config, "config");
        this.allocator = Objects.requireNonNull(allocator, "allocator");
        this.driverFactory = Objects.requireNonNull(driverFactory, "driverFactory");
        this.masterAddress = Objects.requireNonNull(masterAddress, "masterAddress");
        this.registeredWorkerCount =
                Objects.requireNonNull(registeredWorkerCount, "registeredWorkerCount");
    }

    /**
     * Resolves the worker plan and starts launching the job's dedicated workers.
     *
     * <p>Returns after the driver is initialized and all launches have been requested; call {@link
     * #awaitWorkerRegistration()} before scheduling tasks on the workers.
     *
     * @param requiredSlots total slots the job's task groups need
     * @param jobOverride optional job-level worker specification, or null for the cluster default
     * @param eligibleHosts hosts allowed by the job's tag filter, or null/empty for every host
     * @throws IllegalArgumentException when the resolved plan exceeds a configured limit
     * @throws IllegalStateException when no eligible host can place the derived worker count
     */
    public synchronized void prepare(
            int requiredSlots, WorkerSpecification jobOverride, Collection<String> eligibleHosts) {
        prepare(config.resolve(requiredSlots, jobOverride), eligibleHosts, null);
    }

    /**
     * Prepares the workers of a job from a plan resolved earlier and possibly persisted with it.
     *
     * <p>A recovered job passes the persisted plan, so its worker count and specification do not
     * depend on the defaults of whichever coordinator happens to be active. A takeover callback may
     * claim children a previous coordinator launched; only the missing count is launched here.
     *
     * @param resolved immutable plan resolved at submission or read from the persisted job
     * @param eligibleHosts hosts allowed by the job's tag filter, or null/empty for every host
     * @param claim optional claim of already-running workers, or null for a fresh job
     * @throws IllegalArgumentException when the plan exceeds a configured limit
     * @throws IllegalStateException when no eligible host can place the derived worker count
     */
    public synchronized void prepare(
            ResolvedWorkerPlan resolved,
            Collection<String> eligibleHosts,
            ExistingWorkerClaim<WorkerType> claim) {
        Objects.requireNonNull(resolved, "resolved");
        if (group != null) {
            throw new IllegalStateException("Dedicated workers for job " + jobId + " are prepared");
        }
        List<String> hosts =
                eligibleHosts == null ? Collections.emptyList() : new ArrayList<>(eligibleHosts);
        ResourceManagerDriver<WorkerType> driver = driverFactory.create(jobId);
        if (!(driver instanceof HostAwareResourceManagerDriver)) {
            closeQuietly(driver);
            throw new IllegalStateException(
                    "Dedicated worker mode requires a driver that can launch a worker on a chosen "
                            + "host, but "
                            + driver.getClass().getName()
                            + " does not implement "
                            + HostAwareResourceManagerDriver.class.getSimpleName());
        }
        @SuppressWarnings("unchecked")
        HostAwareResourceManagerDriver<WorkerType> hostDriver =
                (HostAwareResourceManagerDriver<WorkerType>) driver;
        int workerCount = resolved.getWorkerCount();
        int alreadyStarted = 0;
        WorkerGroup<WorkerType> preparedGroup;
        DedicatedWorkerRecovery<WorkerType> preparedRecovery;
        try {
            if (claim != null) {
                alreadyStarted =
                        Math.max(
                                0,
                                Math.min(
                                        workerCount,
                                        claim.claim(
                                                driver,
                                                workerCount,
                                                resolved.getWorkerSpecification())));
            }
            preparedGroup =
                    new WorkerGroup<>(
                            "Dedicated job " + jobId,
                            driver,
                            workerCount,
                            resolved.getWorkerSpecification(),
                            config.getStartupTimeoutMillis(),
                            masterAddress,
                            registeredWorkerCount,
                            specification -> launch(hostDriver, specification, workerCount, hosts),
                            this::handleWorkerTerminated,
                            alreadyStarted);
            preparedRecovery =
                    new DedicatedWorkerRecovery<>(
                            "Dedicated job " + jobId,
                            workerCount,
                            preparedGroup::startAdditionalWorker,
                            config.getRestartBackoffMillis(),
                            config.getRestartBackoffMaxMillis(),
                            config.getStartupTimeoutMillis(),
                            config.getMaxConsecutiveStartupFailures(),
                            error -> {
                                waitQueue.failJob(jobId, error);
                                preparedGroup.onError(error);
                            },
                            () -> waitQueue.workerAvailable(jobId));
            preparedRecovery.start(workerCount);
        } catch (RuntimeException e) {
            closeQuietly(driver);
            throw e;
        }
        plan = resolved;
        group = preparedGroup;
        recovery = preparedRecovery;
        preparedGroup.start();
    }

    /**
     * Waits until every derived worker registers within the configured startup deadline.
     *
     * @throws Exception when startup times out or a launch or worker fails
     */
    public void awaitWorkerRegistration() throws Exception {
        requireGroup().awaitWorkerRegistration();
        // A slot request that arrived while the job was still starting waits in the same queue;
        // once every worker has registered it can proceed without waiting for a replacement.
        waitQueue.workerAvailable(jobId);
    }

    /**
     * Completes when startup or worker registration fails; never completes on normal shutdown.
     *
     * @return the group's shared failure future
     */
    public CompletableFuture<Void> getFailureFuture() {
        return requireGroup().getFailureFuture();
    }

    /**
     * Returns the resolved plan, which is also the value to persist with the job.
     *
     * @return the resolved plan, or null before {@link #prepare}
     */
    public ResolvedWorkerPlan getPlan() {
        return plan;
    }

    /** @return owner job id */
    public long getJobId() {
        return jobId;
    }

    /** @return workers known to be running, or 0 before preparation */
    public int getLiveWorkerCount() {
        DedicatedWorkerRecovery<WorkerType> current = recovery;
        return current == null ? 0 : current.liveWorkerCount();
    }

    /** @return replacement workers launching or waiting to launch, or 0 before preparation */
    public int getPendingWorkerCount() {
        DedicatedWorkerRecovery<WorkerType> current = recovery;
        return current == null ? 0 : current.pendingWorkerCount();
    }

    /** @return queue that suspends this job's slot requests while a worker is replaced */
    public DedicatedWorkerWaitQueue getWaitQueue() {
        return waitQueue;
    }

    /**
     * Connects the job's replacement wait to the coordinator's resource manager.
     *
     * <p>The wait length is the job's startup timeout: a request waits no longer than the
     * preparation phase itself, after which it fails with the shared-mode exception.
     *
     * @param resourceManager manager that serves this job's slot requests
     */
    public void enableReplacementWaiting(AbstractResourceManager resourceManager) {
        resourceManager.enableDedicatedWorkerWait(waitQueue, config.getStartupTimeoutMillis());
    }

    /**
     * Stops the job's workers and releases every placement reservation.
     *
     * <p>Safe to call repeatedly and after a failed preparation.
     *
     * @throws Exception when a worker cannot be released
     */
    public void stop() throws Exception {
        DedicatedWorkerRecovery<WorkerType> currentRecovery = recovery;
        if (currentRecovery != null) {
            currentRecovery.close();
        }
        waitQueue.failJob(
                jobId,
                new NoEnoughResourceException(
                        "Dedicated job "
                                + jobId
                                + " is stopping; no replacement worker will come"));
        try {
            WorkerGroup<WorkerType> current = group;
            if (current != null) {
                current.stop();
            }
        } finally {
            allocator.releaseAll(jobId);
        }
    }

    /**
     * Stops the workers, releases reservations, publishes an aborted result if needed, and closes
     * the driver.
     *
     * @throws Exception aggregated cleanup failure
     */
    @Override
    public void close() throws Exception {
        DedicatedWorkerRecovery<WorkerType> currentRecovery = recovery;
        if (currentRecovery != null) {
            currentRecovery.close();
        }
        try {
            WorkerGroup<WorkerType> current = group;
            if (current != null) {
                current.close(CLOSE_DIAGNOSTICS);
            }
        } finally {
            allocator.releaseAll(jobId);
            waitQueue.close();
        }
    }

    private void handleWorkerTerminated(WorkerType worker, String diagnostics) {
        allocator.releaseByResourceId(worker.getResourceID().getResourceIdString());
        DedicatedWorkerRecovery<WorkerType> current = recovery;
        if (current != null) {
            current.workerTerminated(worker, diagnostics);
            return;
        }
        WorkerGroup<WorkerType> group = this.group;
        if (group != null) {
            group.onError(
                    new IllegalStateException(
                            "Dedicated job "
                                    + jobId
                                    + " worker "
                                    + worker.getResourceID().getResourceIdString()
                                    + " terminated before its recovery loop started: "
                                    + diagnostics));
        }
    }

    private WorkerGroup<WorkerType> requireGroup() {
        WorkerGroup<WorkerType> current = group;
        if (current == null) {
            throw new IllegalStateException(
                    "Dedicated workers for job " + jobId + " have not been prepared");
        }
        return current;
    }

    private CompletableFuture<WorkerType> launch(
            HostAwareResourceManagerDriver<WorkerType> driver,
            WorkerSpecification specification,
            int workerCount,
            List<String> eligibleHosts) {
        DedicatedHostAllocator.Reservation reservation =
                allocator.reserve(jobId, specification, eligibleHosts);
        if (reservation == null) {
            return failed(
                    new IllegalStateException(
                            "No eligible host can place worker "
                                    + (allocator.workerCount(jobId) + 1)
                                    + " of "
                                    + workerCount
                                    + " for job "
                                    + jobId
                                    + ": each worker needs "
                                    + specification.getMemoryMb()
                                    + " MiB and the requested hosts are "
                                    + (eligibleHosts.isEmpty()
                                            ? "all registered hosts"
                                            : eligibleHosts.toString())));
        }
        CompletableFuture<WorkerType> launched;
        try {
            launched = driver.requestWorker(specification, reservation.getHostId());
        } catch (RuntimeException e) {
            allocator.release(reservation.getReservationId());
            throw e;
        }
        if (launched == null) {
            allocator.release(reservation.getReservationId());
            return failed(
                    new IllegalStateException(
                            "Driver returned no launch future for job " + jobId + " worker"));
        }
        return launched.whenComplete(
                (worker, error) -> {
                    if (error != null || worker == null) {
                        allocator.release(reservation.getReservationId());
                        return;
                    }
                    allocator.confirm(reservation, worker.getResourceID().getResourceIdString());
                });
    }

    private static <T> CompletableFuture<T> failed(Throwable error) {
        CompletableFuture<T> future = new CompletableFuture<>();
        future.completeExceptionally(error);
        return future;
    }

    private static void closeQuietly(ResourceManagerDriver<?> driver) {
        try {
            driver.close();
        } catch (Exception ignored) {
            // The caller reports the unsupported driver, not a secondary close failure.
        }
    }
}
