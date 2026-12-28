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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated.process;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Splits a worker's total memory into JVM regions.
 *
 * <p>Passing the total as {@code -Xmx} would make the JVM alone consume it and leave no room for
 * metaspace, direct buffers and JVM overhead, which ends in the host OOM killer instead of a heap
 * error. The split follows the Flink formula: fixed metaspace, 10% JVM overhead clamped to 192–1024
 * MiB, a direct-memory region between 10% and 20%, and the remainder as heap.
 */
@Experimental
public final class WorkerJvmMemoryPlan {

    private static final long METASPACE_MB = 256L;
    private static final long MIN_JVM_OVERHEAD_MB = 192L;
    private static final long MAX_JVM_OVERHEAD_MB = 1024L;
    private static final long MIN_DIRECT_MB = 64L;
    private static final long MIN_HEAP_MB = 64L;

    private final long totalMb;
    private final long heapMb;
    private final long jvmOverheadMb;
    private final long directMb;

    private WorkerJvmMemoryPlan(long totalMb, long heapMb, long jvmOverheadMb, long directMb) {
        this.totalMb = totalMb;
        this.heapMb = heapMb;
        this.jvmOverheadMb = jvmOverheadMb;
        this.directMb = directMb;
    }

    /**
     * Computes the split for one worker.
     *
     * @param totalMemoryMb total memory the worker may use, including JVM overhead
     * @return the plan
     * @throws IllegalArgumentException when the total cannot host a usable worker
     */
    public static WorkerJvmMemoryPlan of(int totalMemoryMb) {
        if (totalMemoryMb <= 0) {
            throw new IllegalArgumentException(
                    "Worker memory must be positive, got " + totalMemoryMb);
        }
        long overhead = clamp(totalMemoryMb / 10, MIN_JVM_OVERHEAD_MB, MAX_JVM_OVERHEAD_MB);
        long direct = clamp(totalMemoryMb / 10, MIN_DIRECT_MB, totalMemoryMb / 5);
        long heap = totalMemoryMb - METASPACE_MB - overhead - direct;
        if (heap < MIN_HEAP_MB) {
            throw new IllegalArgumentException(
                    "Worker memory of "
                            + totalMemoryMb
                            + " MiB leaves only "
                            + Math.max(heap, 0)
                            + " MiB of heap after metaspace, JVM overhead and direct memory; "
                            + "configure at least "
                            + (METASPACE_MB + 2 * MIN_JVM_OVERHEAD_MB + MIN_DIRECT_MB + MIN_HEAP_MB)
                            + " MiB");
        }
        return new WorkerJvmMemoryPlan(totalMemoryMb, heap, overhead, direct);
    }

    public long getTotalMb() {
        return totalMb;
    }

    public long getHeapMb() {
        return heapMb;
    }

    public long getJvmOverheadMb() {
        return jvmOverheadMb;
    }

    public long getDirectMb() {
        return directMb;
    }

    public long getMetaspaceMb() {
        return METASPACE_MB;
    }

    /**
     * Builds the JVM options that enforce this plan.
     *
     * @param cpuCores value for {@code -XX:ActiveProcessorCount}
     * @return immutable option list
     */
    public List<String> jvmArguments(int cpuCores) {
        if (cpuCores <= 0) {
            throw new IllegalArgumentException("CPU cores must be positive, got " + cpuCores);
        }
        List<String> arguments = new ArrayList<>();
        arguments.add("-Xms" + heapMb + "m");
        arguments.add("-Xmx" + heapMb + "m");
        arguments.add("-XX:MaxMetaspaceSize=" + METASPACE_MB + "m");
        arguments.add("-XX:MaxDirectMemorySize=" + directMb + "m");
        arguments.add("-XX:ActiveProcessorCount=" + cpuCores);
        return Collections.unmodifiableList(arguments);
    }

    @Override
    public String toString() {
        return "WorkerJvmMemoryPlan(total="
                + totalMb
                + "m, heap="
                + heapMb
                + "m, metaspace="
                + METASPACE_MB
                + "m, direct="
                + directMb
                + "m, overhead="
                + jvmOverheadMb
                + "m)";
    }

    private static long clamp(long value, long minimum, long maximum) {
        return Math.max(minimum, Math.min(maximum, value));
    }
}
