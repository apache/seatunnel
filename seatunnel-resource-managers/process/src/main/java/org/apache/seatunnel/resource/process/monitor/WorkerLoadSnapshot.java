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

package org.apache.seatunnel.resource.process.monitor;

import org.apache.seatunnel.resource.process.cgroup.JobProcessCgroup;

import lombok.Value;
import lombok.experimental.Accessors;

import java.util.List;
import java.util.Map;

/**
 * A complete heartbeat. The start time fences deployments that finish while OS reads are in
 * progress. A memory-only check has no heartbeat timestamp or CPU and GC deltas.
 */
@Value
@Accessors(fluent = true)
public class WorkerLoadSnapshot {
    long startedAt;
    double cpu;
    double heap;
    double disk;
    long gcMillis;
    Memory memory;

    /** A container or ancestor with a finite memory limit. */
    @Value
    @Accessors(fluent = true)
    public static class Limit {
        long totalBytes;
        long freeBytes;
    }

    /** Host availability, highest utilization, and usage of each exact executor generation. */
    @Value
    @Accessors(fluent = true)
    public static class Memory {
        long availableBytes;
        double used;
        List<Limit> limits;
        Map<JobProcessCgroup, Long> usage;

        public Memory(
                long availableBytes,
                double used,
                List<Limit> limits,
                Map<JobProcessCgroup, Long> usage) {
            this.availableBytes = availableBytes;
            this.used = used;
            this.limits = List.copyOf(limits);
            this.usage = Map.copyOf(usage);
        }

        public long usageBytes(JobProcessCgroup group) {
            return group == null ? 0 : usage.getOrDefault(group, 0L);
        }
    }
}
