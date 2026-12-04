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

import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDriver;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceIDRetrievable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Reconciles the dedicated workers of one job after a coordinator change.
 *
 * <p>The new coordinator knows the job's persisted worker count and specification but not which
 * processes the previous coordinator started. It waits for a short grace period, or until the
 * active agents finish their first report, then claims the reported workers through {@link
 * HostAwareResourceManagerDriver#adoptWorkers}. Claimed workers are recorded in the placement
 * ledger, extras beyond the expected count are released, and the returned missing count tells the
 * replacement loop how many workers to launch.
 *
 * <p>Waiting is bounded: an agent that never answers costs at most the grace period, after which
 * every worker counts as missing, so recovery can proceed. The call blocks its caller and belongs
 * on the job recovery thread, not on a coordinator operation thread.
 *
 * <p>Reports are job-scoped: the caller supplies only the workers that belong to this job.
 */
public final class DedicatedWorkerTakeover<WorkerType extends ResourceIDRetrievable> {

    private static final Logger LOG = LoggerFactory.getLogger(DedicatedWorkerTakeover.class);

    /** Source of the workers an agent round currently reports for the job. */
    @FunctionalInterface
    public interface ReportSource<WorkerType> {

        /**
         * Returns the workers reported for this job, grouped by host.
         *
         * @return host to workers; empty until an agent has answered
         */
        Map<String, List<WorkerType>> workersByHost();
    }

    private final long jobId;
    private final String ownerName;
    private final long gracePeriodMillis;
    private final long pollIntervalMillis;

    /**
     * Creates the takeover for one job.
     *
     * @param jobId job being recovered
     * @param ownerName owner description used in messages
     * @param gracePeriodMillis how long to wait for the first agent report
     * @param pollIntervalMillis delay between report polls while waiting
     */
    public DedicatedWorkerTakeover(
            long jobId, String ownerName, long gracePeriodMillis, long pollIntervalMillis) {
        if (jobId <= 0) {
            throw new IllegalArgumentException("jobId must be positive");
        }
        this.jobId = jobId;
        this.ownerName = Objects.requireNonNull(ownerName, "ownerName");
        if (gracePeriodMillis < 0) {
            throw new IllegalArgumentException("gracePeriodMillis must not be negative");
        }
        if (pollIntervalMillis <= 0) {
            throw new IllegalArgumentException("pollIntervalMillis must be positive");
        }
        this.gracePeriodMillis = gracePeriodMillis;
        this.pollIntervalMillis = pollIntervalMillis;
    }

    /**
     * Claims the reported workers and reports how many replacements are still needed.
     *
     * @param driver new driver instance for this job
     * @param source current agent report for the job
     * @param expectedWorkers persisted worker count of the job
     * @param allocator placement ledger to update, or null to skip ledger recovery
     * @param specification persisted worker specification, required when the allocator is given
     * @return what was claimed, what was released, and how many workers are missing
     */
    public Result<WorkerType> takeOver(
            ResourceManagerDriver<WorkerType> driver,
            ReportSource<WorkerType> source,
            int expectedWorkers,
            DedicatedHostAllocator allocator,
            WorkerSpecification specification) {
        Objects.requireNonNull(driver, "driver");
        Objects.requireNonNull(source, "source");
        if (expectedWorkers <= 0) {
            throw new IllegalArgumentException("expectedWorkers must be positive");
        }
        if (allocator != null) {
            Objects.requireNonNull(specification, "specification");
        }
        Map<String, List<WorkerType>> report = awaitReport(source);
        Set<WorkerType> adopted = new LinkedHashSet<>();
        Map<WorkerType, String> adoptedHosts = new LinkedHashMap<>();
        List<WorkerType> released = new ArrayList<>();
        Set<String> seen = new LinkedHashSet<>();
        for (Map.Entry<String, List<WorkerType>> entry : report.entrySet()) {
            List<WorkerType> candidates = entry.getValue();
            if (candidates == null || candidates.isEmpty()) {
                continue;
            }
            Set<WorkerType> accepted =
                    claim(driver, entry.getKey(), candidates, adoptedHosts.keySet());
            for (WorkerType worker : candidates) {
                if (!accepted.contains(worker) || !seen.add(resourceId(worker))) {
                    continue;
                }
                if (adopted.size() < expectedWorkers) {
                    adopted.add(worker);
                    adoptedHosts.put(worker, entry.getKey());
                } else {
                    released.add(worker);
                }
            }
        }
        int failedReleases = 0;
        for (WorkerType worker : released) {
            try {
                driver.releaseWorker(worker);
            } catch (RuntimeException e) {
                failedReleases++;
                LOG.warn("Cannot release extra worker {} of {}", resourceId(worker), ownerName, e);
            }
        }
        if (allocator != null) {
            for (Map.Entry<WorkerType, String> entry : adoptedHosts.entrySet()) {
                allocator.adopt(jobId, entry.getValue(), specification, resourceId(entry.getKey()));
            }
        }
        int missing = Math.max(0, expectedWorkers - adopted.size());
        LOG.info(
                "Takeover of {} claimed {} worker(s), released {} extra worker(s) "
                        + "({} release failure(s)); {} replacement(s) needed",
                ownerName,
                adopted.size(),
                released.size(),
                failedReleases,
                missing);
        return new Result<>(new ArrayList<>(adopted), released, missing);
    }

    private Set<WorkerType> claim(
            ResourceManagerDriver<WorkerType> driver,
            String hostId,
            List<WorkerType> candidates,
            Set<WorkerType> alreadyAdopted) {
        if (!(driver instanceof HostAwareResourceManagerDriver)) {
            return Collections.emptySet();
        }
        List<WorkerType> claimable = new ArrayList<>(candidates.size());
        for (WorkerType worker : candidates) {
            if (!alreadyAdopted.contains(worker)) {
                claimable.add(worker);
            }
        }
        if (claimable.isEmpty()) {
            return Collections.emptySet();
        }
        try {
            @SuppressWarnings("unchecked")
            HostAwareResourceManagerDriver<WorkerType> hostDriver =
                    (HostAwareResourceManagerDriver<WorkerType>) driver;
            Set<WorkerType> accepted = hostDriver.adoptWorkers(hostId, claimable);
            return accepted == null ? Collections.emptySet() : accepted;
        } catch (RuntimeException e) {
            LOG.warn("Cannot claim workers reported on host {} for {}", hostId, ownerName, e);
            return Collections.emptySet();
        }
    }

    private Map<String, List<WorkerType>> awaitReport(ReportSource<WorkerType> source) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(gracePeriodMillis);
        while (true) {
            Map<String, List<WorkerType>> report = collect(source);
            if (!report.isEmpty()) {
                return report;
            }
            long remainingNanos = deadline - System.nanoTime();
            if (remainingNanos <= 0) {
                return report;
            }
            long sleepMillis =
                    Math.max(
                            1L,
                            Math.min(
                                    pollIntervalMillis,
                                    TimeUnit.NANOSECONDS.toMillis(remainingNanos)));
            try {
                Thread.sleep(sleepMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return report;
            }
        }
    }

    private Map<String, List<WorkerType>> collect(ReportSource<WorkerType> source) {
        try {
            Map<String, List<WorkerType>> report = source.workersByHost();
            return report == null || report.isEmpty()
                    ? Collections.emptyMap()
                    : Collections.unmodifiableMap(report);
        } catch (RuntimeException e) {
            LOG.warn("Cannot read the worker report for {}; retrying", ownerName, e);
            return Collections.emptyMap();
        }
    }

    private static String resourceId(ResourceIDRetrievable worker) {
        return worker.getResourceID().getResourceIdString();
    }

    /** Outcome of one takeover pass. */
    public static final class Result<WorkerType> {

        private final List<WorkerType> adopted;
        private final List<WorkerType> released;
        private final int missing;

        private Result(List<WorkerType> adopted, List<WorkerType> released, int missing) {
            this.adopted = Collections.unmodifiableList(new ArrayList<>(adopted));
            this.released = Collections.unmodifiableList(new ArrayList<>(released));
            this.missing = missing;
        }

        /** @return workers the driver now owns */
        public List<WorkerType> getAdopted() {
            return adopted;
        }

        /** @return extra workers released because the job needs fewer than were reported */
        public List<WorkerType> getReleased() {
            return released;
        }

        /** @return workers that must be launched before the job is complete again */
        public int getMissing() {
            return missing;
        }
    }
}
