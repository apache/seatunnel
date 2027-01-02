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

package org.apache.seatunnel.resource.process.config;

import org.apache.seatunnel.engine.common.config.EngineConfig;

import lombok.AccessLevel;
import lombok.Builder;
import lombok.Value;
import lombok.experimental.Accessors;

import java.util.concurrent.TimeUnit;

/** Worker limits resolved once, before accepting the first slot request. */
@Value
@Accessors(fluent = true)
@Builder(access = AccessLevel.PRIVATE)
public class AdmissionSettings {
    int processLimit;
    int concurrentStarts;
    int defaultHeapMb;
    int maxHeapMb;
    int processMemoryMb;
    long memoryReserveBytes;
    long maxAgeNanos;
    long maxGcMillis;
    int overloadSamples;
    int recoverySamples;
    double cpuLimit;
    double heapLimit;
    double memoryLimit;
    double diskLimit;

    /** Validate thresholds and charge aggregate budgets at the full cgroup limits. */
    public static AdmissionSettings resolve(EngineConfig config) {
        int maxHeapMb = config.jobProcessHeapLimitMb();
        if (config.getWorkerLoadSampleIntervalMs() <= 0
                || config.getWorkerLoadMaxSampleAgeMs() <= config.getWorkerLoadSampleIntervalMs()
                || config.getWorkerLoadMaxGcTimeMs() <= 0
                || config.getWorkerLoadOverloadSamples() <= 0
                || config.getWorkerLoadRecoverySamples() <= 0) {
            throw new IllegalArgumentException(
                    "worker-load-protection requires positive intervals and counts, with max-sample-age-ms greater than sample-interval-ms");
        }
        if (config.getJobProcessLimit() <= 0) {
            throw new IllegalArgumentException("job-process-limit must be positive");
        }
        if (config.getJobProcessTotalMemoryMb() < 0
                || config.getJobProcessTotalCpuMillis() < 0
                || config.getJobProcessMaxConcurrentStarts() < 0
                || config.getJobProcessMaxSlots() < 0
                || config.getWorkerLoadMinAvailableMemoryMb() < 0) {
            throw new IllegalArgumentException("Worker admission limits must not be negative");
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

        int starts = config.getJobProcessMaxConcurrentStarts();
        return AdmissionSettings.builder()
                .processLimit(effectiveLimit(config))
                .concurrentStarts(starts == 0 ? Integer.MAX_VALUE : starts)
                .defaultHeapMb(config.getJobProcessHeapMb())
                .maxHeapMb(maxHeapMb)
                .processMemoryMb(config.getJobProcessMemoryMb())
                .memoryReserveBytes((long) config.getWorkerLoadMinAvailableMemoryMb() << 20)
                .maxAgeNanos(TimeUnit.MILLISECONDS.toNanos(config.getWorkerLoadMaxSampleAgeMs()))
                .maxGcMillis(config.getWorkerLoadMaxGcTimeMs())
                .overloadSamples(config.getWorkerLoadOverloadSamples())
                .recoverySamples(config.getWorkerLoadRecoverySamples())
                .cpuLimit(config.getWorkerLoadMaxSystemCpuUsage())
                .heapLimit(config.getWorkerLoadMaxJvmHeapUsage())
                .memoryLimit(config.getWorkerLoadMaxSystemMemoryUsage())
                .diskLimit(config.getWorkerLoadMaxDiskUsage())
                .build();
    }

    private static int effectiveLimit(EngineConfig config) {
        int totalMemory = config.getJobProcessTotalMemoryMb();
        int totalCpu = config.getJobProcessTotalCpuMillis();
        int limit = config.getJobProcessLimit();
        if (totalMemory == 0 && totalCpu == 0) {
            return limit;
        }
        int memory = config.getJobProcessMemoryMb();
        int cpu = config.getJobProcessCpuMillis();
        if (memory <= 0
                || cpu <= 0
                || (totalMemory > 0 && totalMemory < memory)
                || (totalCpu > 0 && totalCpu < cpu)) {
            throw new IllegalArgumentException(
                    "Aggregate budgets require cgroup limits and room for at least one job process");
        }
        if (totalMemory > 0) {
            limit = Math.min(limit, totalMemory / memory);
        }
        return totalCpu == 0 ? limit : Math.min(limit, totalCpu / cpu);
    }
}
