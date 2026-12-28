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

package org.apache.seatunnel.engine.cluster.repository;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.metadata.JobLifecycleState;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Everything that becomes true when a job reaches a terminal state.
 *
 * <p>It is committed as one batch: terminal job state, finish timestamp, vertex and metric blob
 * references, and the release of every slot the job still holds. A crash can therefore never leave
 * a finished job owning slots, which is the invariant that let the Hazelcast implementation remove
 * its cleanup lock.
 */
@Experimental
public final class JobTerminalState {

    private final long jobId;
    private final JobLifecycleState finalState;
    private final long finishTime;
    private final String vertexInformationDigest;
    private final String metricsDigest;
    private final List<String> slotsToRelease;

    public JobTerminalState(
            long jobId,
            JobLifecycleState finalState,
            long finishTime,
            String vertexInformationDigest,
            String metricsDigest,
            List<String> slotsToRelease) {
        if (jobId <= 0) {
            throw new IllegalArgumentException("jobId must be positive, got " + jobId);
        }
        if (finalState == null || !finalState.isTerminal()) {
            throw new IllegalArgumentException(
                    "JobTerminalState requires a terminal state, got " + finalState);
        }
        Objects.requireNonNull(slotsToRelease, "slotsToRelease");
        List<String> slots = new ArrayList<>(slotsToRelease.size());
        for (String slotId : slotsToRelease) {
            Objects.requireNonNull(slotId, "slotId");
            if (slotId.trim().isEmpty()) {
                throw new IllegalArgumentException("slotId must not be blank");
            }
            slots.add(slotId);
        }
        this.jobId = jobId;
        this.finalState = finalState;
        this.finishTime = finishTime;
        this.vertexInformationDigest =
                Objects.requireNonNull(vertexInformationDigest, "vertexInformationDigest");
        this.metricsDigest = Objects.requireNonNull(metricsDigest, "metricsDigest");
        this.slotsToRelease = Collections.unmodifiableList(slots);
    }

    public long getJobId() {
        return jobId;
    }

    public JobLifecycleState getFinalState() {
        return finalState;
    }

    public long getFinishTime() {
        return finishTime;
    }

    public String getVertexInformationDigest() {
        return vertexInformationDigest;
    }

    public String getMetricsDigest() {
        return metricsDigest;
    }

    public List<String> getSlotsToRelease() {
        return slotsToRelease;
    }

    @Override
    public String toString() {
        return "JobTerminalState{jobId="
                + jobId
                + ", finalState="
                + finalState
                + ", slotsToRelease="
                + slotsToRelease
                + "}";
    }
}
