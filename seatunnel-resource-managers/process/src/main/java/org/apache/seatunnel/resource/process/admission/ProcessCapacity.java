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

/** Computes the cold-start budget independently of reuse by an already admitted job. */
public final class ProcessCapacity {
    private final int processes;
    private final int starts;
    private final long remainingBytes;
    private final long requiredBytes;

    public ProcessCapacity(int processes, int starts, long remainingBytes, long requiredBytes) {
        this.processes = processes;
        this.starts = starts;
        this.remainingBytes = remainingBytes;
        this.requiredBytes = requiredBytes;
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
