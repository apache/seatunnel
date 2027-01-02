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

import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions.WorkerServerConfigOptions;
import org.apache.seatunnel.resource.process.config.AdmissionSettings;
import org.apache.seatunnel.resource.process.monitor.WorkerLoadSnapshot;

/** One capacity calculation for a slot decision, a heartbeat or the last check before fork. */
public final class ProcessCapacity {
    private final int processes;
    private final long processBytes;
    private final long requiredBytes;
    private final long sampledAt;
    private int starts;
    private long remainingBytes;

    public ProcessCapacity(
            AdmissionSettings settings,
            int allocated,
            int heapMb,
            long sampledAt,
            long availableBytes) {
        this.processes = settings.processLimit() - allocated;
        this.starts = settings.concurrentStarts();
        this.processBytes = (long) settings.processMemoryMb() << 20;
        this.requiredBytes = reservationBytes(heapMb);
        this.sampledAt = sampledAt;
        this.remainingBytes = availableBytes;
    }

    /**
     * The free-memory reserve and the usage ceiling protect overlapping bytes in each container.
     */
    static long headroom(AdmissionSettings settings, WorkerLoadSnapshot.Memory memory) {
        long reserve = settings.memoryReserveBytes();
        long available = memory.availableBytes() - reserve;
        for (WorkerLoadSnapshot.Limit limit : memory.limits()) {
            long margin = limit.totalBytes() - (long) (settings.memoryLimit() * limit.totalBytes());
            long free = limit.freeBytes();
            available = Math.min(available, Math.min(free - reserve, Math.max(0, free - margin)));
        }
        return available;
    }

    private long reservationBytes(int heapMb) {
        return processBytes > 0 ? processBytes : (long) heapMb << 20;
    }

    /**
     * A cgroup's measured usage has already reduced free memory. Reserve only the unused limit.
     * Without a cgroup, charge the requested heap until a sample starts after the first deployment.
     */
    public void reserve(int heapMb, long readyAt, long usedBytes) {
        if (readyAt == 0) {
            starts--;
        }
        if (processBytes > 0) {
            remainingBytes -= processBytes - Math.min(processBytes, usedBytes);
        } else if (readyAt == 0 || sampledAt - readyAt < 0) {
            remainingBytes -= reservationBytes(heapMb);
        }
    }

    /** A granted job already owns its process and launch slots. Only memory needs rechecking. */
    public boolean hasMemory() {
        return remainingBytes >= requiredBytes;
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
        if (!hasMemory()) {
            return "insufficient memory";
        }
        return null;
    }
}
