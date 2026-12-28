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

package org.apache.seatunnel.engine.common.config.server;

import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;

import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;

import java.util.Objects;

/**
 * Cluster-level defaults and limits for dedicated per-job workers.
 *
 * <p>A job may override the worker specification within these limits, but never the derived worker
 * count. Resolving the specification and the count in one place keeps the decision reproducible:
 * the resolved plan can be persisted with the job, so a coordinator switch reads it instead of
 * recomputing from whichever coordinator happens to be active.
 */
@Getter
@EqualsAndHashCode
public final class DedicatedWorkerConfig {
    public static final int DEFAULT_MEMORY_MB =
            DedicatedWorkerOptions.DEFAULT_MEMORY_MB.defaultValue();
    public static final int DEFAULT_CPU_CORES =
            DedicatedWorkerOptions.DEFAULT_CPU_CORES.defaultValue();
    public static final int DEFAULT_SLOTS = DedicatedWorkerOptions.DEFAULT_SLOTS.defaultValue();
    public static final long DEFAULT_STARTUP_TIMEOUT_MILLIS =
            DedicatedWorkerOptions.STARTUP_TIMEOUT_MILLIS.defaultValue();
    public static final int DEFAULT_MAX_CONCURRENT_LAUNCHES_PER_HOST =
            DedicatedWorkerOptions.MAX_CONCURRENT_LAUNCHES_PER_HOST.defaultValue();
    public static final long DEFAULT_RESTART_BACKOFF_MILLIS =
            DedicatedWorkerOptions.RESTART_BACKOFF_MILLIS.defaultValue();
    public static final long DEFAULT_RESTART_BACKOFF_MAX_MILLIS =
            DedicatedWorkerOptions.RESTART_BACKOFF_MAX_MILLIS.defaultValue();
    public static final int DEFAULT_MAX_CONSECUTIVE_STARTUP_FAILURES =
            DedicatedWorkerOptions.MAX_CONSECUTIVE_STARTUP_FAILURES.defaultValue();

    private final int defaultMemoryMb;
    private final int defaultCpuCores;
    private final int defaultSlots;
    private final long startupTimeoutMillis;
    /** Null means no count limit. */
    private final Integer maxCountPerJob;
    /** Null means no per-worker memory limit. */
    private final Integer maxMemoryMbPerWorker;
    /** Null means the agent-reported host capacity is authoritative. */
    private final Integer maxMemoryMbPerHost;

    private final int maxConcurrentLaunchesPerHost;
    private final String portRange;
    private final long restartBackoffMillis;
    private final long restartBackoffMaxMillis;
    private final int maxConsecutiveStartupFailures;

    /** Creates the default configuration used when the section is absent. */
    public DedicatedWorkerConfig() {
        this(
                DEFAULT_MEMORY_MB,
                DEFAULT_CPU_CORES,
                DEFAULT_SLOTS,
                DEFAULT_STARTUP_TIMEOUT_MILLIS,
                null,
                null,
                null,
                DEFAULT_MAX_CONCURRENT_LAUNCHES_PER_HOST,
                DedicatedWorkerOptions.PORT_RANGE.defaultValue(),
                null,
                null,
                null);
    }

    /**
     * Validates the resolved cluster configuration.
     *
     * @param defaultMemoryMb default total worker memory in MiB
     * @param defaultCpuCores default CPU cores per worker
     * @param defaultSlots default slots per worker
     * @param startupTimeoutMillis positive preparation deadline
     * @param maxCountPerJob optional worker-count cap
     * @param maxMemoryMbPerWorker optional per-worker memory cap
     * @param maxMemoryMbPerHost optional per-host memory cap
     * @param maxConcurrentLaunchesPerHost positive per-host launch concurrency
     * @param portRange inbound port range, with {@code 0} meaning an OS-assigned port
     * @param restartBackoffMillis initial replacement delay; null keeps the default
     * @param restartBackoffMaxMillis replacement delay cap; null keeps the default
     * @param maxConsecutiveStartupFailures circuit-breaker threshold; null keeps the default
     */
    @Builder(toBuilder = true)
    public DedicatedWorkerConfig(
            int defaultMemoryMb,
            int defaultCpuCores,
            int defaultSlots,
            long startupTimeoutMillis,
            Integer maxCountPerJob,
            Integer maxMemoryMbPerWorker,
            Integer maxMemoryMbPerHost,
            int maxConcurrentLaunchesPerHost,
            String portRange,
            Long restartBackoffMillis,
            Long restartBackoffMaxMillis,
            Integer maxConsecutiveStartupFailures) {
        requirePositive(defaultMemoryMb, "dedicated-worker.default-memory-mb");
        requirePositive(defaultCpuCores, "dedicated-worker.default-cpu-cores");
        requirePositive(defaultSlots, "dedicated-worker.default-slots");
        if (startupTimeoutMillis <= 0) {
            throw new IllegalArgumentException(
                    "dedicated-worker.startup-timeout-millis must be positive");
        }
        if (maxCountPerJob != null && maxCountPerJob <= 0) {
            throw new IllegalArgumentException(
                    "dedicated-worker.max-count-per-job must be positive when configured");
        }
        if (maxMemoryMbPerWorker != null && maxMemoryMbPerWorker <= 0) {
            throw new IllegalArgumentException(
                    "dedicated-worker.max-memory-mb-per-worker must be positive when configured");
        }
        if (maxMemoryMbPerHost != null && maxMemoryMbPerHost <= 0) {
            throw new IllegalArgumentException(
                    "dedicated-worker.max-memory-mb-per-host must be positive when configured");
        }
        if (maxConcurrentLaunchesPerHost <= 0) {
            throw new IllegalArgumentException(
                    "dedicated-worker.max-concurrent-launches-per-host must be positive");
        }
        this.defaultMemoryMb = defaultMemoryMb;
        this.defaultCpuCores = defaultCpuCores;
        this.defaultSlots = defaultSlots;
        this.startupTimeoutMillis = startupTimeoutMillis;
        this.maxCountPerJob = maxCountPerJob;
        this.maxMemoryMbPerWorker = maxMemoryMbPerWorker;
        this.maxMemoryMbPerHost = maxMemoryMbPerHost;
        this.maxConcurrentLaunchesPerHost = maxConcurrentLaunchesPerHost;
        this.portRange =
                Objects.requireNonNull(portRange, "dedicated-worker.port-range must not be null");
        long resolvedBackoffMillis =
                restartBackoffMillis == null
                        ? DEFAULT_RESTART_BACKOFF_MILLIS
                        : restartBackoffMillis;
        long resolvedBackoffMaxMillis =
                restartBackoffMaxMillis == null
                        ? DEFAULT_RESTART_BACKOFF_MAX_MILLIS
                        : restartBackoffMaxMillis;
        int resolvedMaxConsecutiveFailures =
                maxConsecutiveStartupFailures == null
                        ? DEFAULT_MAX_CONSECUTIVE_STARTUP_FAILURES
                        : maxConsecutiveStartupFailures;
        if (resolvedBackoffMillis <= 0) {
            throw new IllegalArgumentException(
                    "dedicated-worker.restart-backoff-millis must be positive");
        }
        if (resolvedBackoffMaxMillis < resolvedBackoffMillis) {
            throw new IllegalArgumentException(
                    "dedicated-worker.restart-backoff-max-millis must not be less than "
                            + "dedicated-worker.restart-backoff-millis");
        }
        if (resolvedMaxConsecutiveFailures <= 0) {
            throw new IllegalArgumentException(
                    "dedicated-worker.max-consecutive-startup-failures must be positive");
        }
        this.restartBackoffMillis = resolvedBackoffMillis;
        this.restartBackoffMaxMillis = resolvedBackoffMaxMillis;
        this.maxConsecutiveStartupFailures = resolvedMaxConsecutiveFailures;
    }

    /**
     * Builds the default specification used when a job does not override it.
     *
     * @return cluster default worker specification
     */
    public WorkerSpecification defaultWorkerSpecification() {
        return new WorkerSpecification(defaultMemoryMb, defaultCpuCores, defaultSlots);
    }

    /**
     * Resolves the worker specification and derived count for a job.
     *
     * @param requiredSlots total slots the job's task groups need
     * @param jobOverride optional specification supplied by the job
     * @return immutable resolved plan
     * @throws IllegalArgumentException when the resolved plan exceeds a configured limit
     */
    public ResolvedWorkerPlan resolve(int requiredSlots, WorkerSpecification jobOverride) {
        WorkerSpecification specification =
                jobOverride == null ? defaultWorkerSpecification() : jobOverride;
        if (maxMemoryMbPerWorker != null && specification.getMemoryMb() > maxMemoryMbPerWorker) {
            throw new IllegalArgumentException(
                    "Dedicated worker memory "
                            + specification.getMemoryMb()
                            + " MiB exceeds dedicated-worker.max-memory-mb-per-worker "
                            + maxMemoryMbPerWorker);
        }
        int workerCount = WorkerSizing.workerCount(requiredSlots, specification.getSlots());
        if (maxCountPerJob != null && workerCount > maxCountPerJob) {
            throw new IllegalArgumentException(
                    "Job needs "
                            + requiredSlots
                            + " slots, which requires "
                            + workerCount
                            + " dedicated workers with "
                            + specification.getSlots()
                            + " slots each, exceeding dedicated-worker.max-count-per-job "
                            + maxCountPerJob
                            + "; increase the slots per worker or the limit");
        }
        return new ResolvedWorkerPlan(requiredSlots, specification, workerCount);
    }

    private static void requirePositive(int value, String key) {
        if (value <= 0) {
            throw new IllegalArgumentException(key + " must be positive");
        }
    }
}
