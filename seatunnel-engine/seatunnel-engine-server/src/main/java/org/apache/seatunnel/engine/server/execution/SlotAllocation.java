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

package org.apache.seatunnel.engine.server.execution;

/**
 * A slot can be assigned many times. One assignment belongs to exactly one execution, including
 * when its first message is a cancellation. The slot service owns this record until release.
 * Neither the thread nor the process backend needs a separate cache of early cancellations.
 */
public final class SlotAllocation {
    private final long jobId;
    private final String sequence;
    private final Integer requestedHeapMb;
    private TaskGroupLocation location;
    private long executionId;
    private boolean closed;

    public SlotAllocation(long jobId, String sequence) {
        this(jobId, sequence, null);
    }

    public SlotAllocation(long jobId, String sequence, Integer requestedHeapMb) {
        this.jobId = jobId;
        this.sequence = sequence;
        this.requestedHeapMb = requestedHeapMb;
    }

    public Integer requestedHeapMb() {
        return requestedHeapMb;
    }

    public String sequence() {
        return sequence;
    }

    /** Check again under the backend's publication lock before making work visible. */
    public synchronized boolean admit(TaskGroupLocation target, long id) {
        return !closed && bind(target, id);
    }

    /** A duplicate close is harmless. A conflicting identity never closes this assignment. */
    public synchronized boolean close(TaskGroupLocation target, long id) {
        if (!bind(target, id)) {
            return false;
        }
        closed = true;
        return true;
    }

    private boolean bind(TaskGroupLocation target, long id) {
        if (target.getJobId() != jobId) {
            return false;
        }
        if (location == null) {
            location = target;
            executionId = id;
        }
        return executionId == id && location.equals(target);
    }
}
