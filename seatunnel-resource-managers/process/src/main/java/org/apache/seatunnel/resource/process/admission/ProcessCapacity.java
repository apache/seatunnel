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

package org.apache.seatunnel.resource.process.admission;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions.WorkerServerConfigOptions;

/** Computes the cold-start budget independently of reuse by an already admitted job. */
/** Remaining cold-start budget for one decision under the worker allocation lock. */
public final class ProcessCapacity {
    private final int processes;
    private int starts;
    private long remainingBytes;
    private final long requiredBytes;

    public ProcessCapacity(int processes, int starts, long remainingBytes, long requiredBytes) {
        this.processes = processes;
        this.starts = starts;
        this.remainingBytes = remainingBytes;
        this.requiredBytes = requiredBytes;
    }

    /** Aggregate budgets use full per-process cgroup limits, never heap or free slot counts. */
    public static int processLimit(EngineConfig config) {
        int totalMemory = config.getJobProcessTotalMemoryMb();
        int totalCpu = config.getJobProcessTotalCpuMillis();
        int limit = config.getJobProcessLimit();
        config.jobProcessHeapLimitMb();
        if (config.getWorkerLoadSampleIntervalMs() <= 0
                || config.getWorkerLoadMaxSampleAgeMs() <= config.getWorkerLoadSampleIntervalMs()
                || config.getWorkerLoadMaxGcTimeMs() <= 0
                || config.getWorkerLoadOverloadSamples() <= 0
                || config.getWorkerLoadRecoverySamples() <= 0) {
            throw new IllegalArgumentException(
                    "worker-load-protection requires positive intervals and counts, with max-sample-age-ms greater than sample-interval-ms");
        }
        if (totalMemory < 0
                || totalCpu < 0
                || config.getJobProcessMaxConcurrentStarts() < 0
                || config.getJobProcessMaxSlots() < 0
                || config.getWorkerLoadMinAvailableMemoryMb() < 0) {
            throw new IllegalArgumentException("Worker admission limits must not be negative");
        }
        if (totalMemory > 0) {
            limit = Math.min(limit, totalMemory / Math.max(1, config.getJobProcessMemoryMb()));
        }
        if (totalCpu > 0) {
            limit = Math.min(limit, totalCpu / Math.max(1, config.getJobProcessCpuMillis()));
        }
        if ((totalMemory > 0 || totalCpu > 0)
                && (config.getJobProcessMemoryMb() <= 0
                        || config.getJobProcessCpuMillis() <= 0
                        || limit < 1)) {
            throw new IllegalArgumentException(
                    "Aggregate budgets require cgroup limits and room for at least one job process");
        }
        for (double value :
                new double[] {
                    config.getWorkerLoadMaxSystemCpuUsage(),
                    config.getWorkerLoadMaxSystemMemoryUsage(),
                    config.getWorkerLoadMaxJvmHeapUsage(),
                    config.getWorkerLoadMaxDiskUsage(),
                    config.getWorkerLoadMaxIpcPendingRatio(),
                    config.getWorkerLoadMaxIpcByteUsage()
                }) {
            if (!(value > 0 && value <= 1)) {
                throw new IllegalArgumentException("Worker load thresholds must be in (0, 1]");
            }
        }
        return limit;
    }

    /** Account for a grant exactly once, including those waiting for a JVM to become ready. */
    public void reserve(long bytes, boolean starting) {
        remainingBytes -= bytes;
        if (starting) {
            starts--;
        }
    }

    public int availableStarts() {
        return Math.max(0, Math.min(processes, starts));
    }

    public long remainingBytes() {
        return Math.max(0, remainingBytes);
    }

    /** Additional jobs that can start concurrently with the current reservations. */
    public int available() {
        return (int) Math.min(remainingBytes() / requiredBytes, availableStarts());
    }

    /** Returns the first exhausted resource for the worker diagnostic view. */
    public String reason() {
        if (processes <= 0) {
            return WorkerServerConfigOptions.JOB_PROCESS_LIMIT.key();
        }
        if (starts <= 0) {
            return WorkerServerConfigOptions.JOB_PROCESS_MAX_CONCURRENT_STARTS.key();
        }
        if (remainingBytes < requiredBytes) {
            return "insufficient memory";
        }
        return null;
    }
}
