/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.server.execution;

import org.apache.seatunnel.engine.server.diagnostic.PendingJobDiagnostic;
import org.apache.seatunnel.engine.server.master.JobMaster;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

public class PendingJobInfo {
    private final PendingSourceState pendingSourceState;
    private final JobMaster jobMaster;
    private final long enqueueTimestamp;
    private final AtomicInteger checkTimes = new AtomicInteger();
    private volatile long lastCheckTime;
    private volatile PendingJobDiagnostic lastSnapshot;
    /** The tag filter {@link #lastSnapshot} was built under. */
    private volatile Map<String, String> lastSnapshotTags;

    public PendingJobInfo(PendingSourceState pendingSourceState, JobMaster jobMaster) {
        this.pendingSourceState = pendingSourceState;
        this.jobMaster = jobMaster;
        this.enqueueTimestamp = System.currentTimeMillis();
        this.lastCheckTime = enqueueTimestamp;
    }

    public PendingSourceState getPendingSourceState() {
        return pendingSourceState;
    }

    public JobMaster getJobMaster() {
        return jobMaster;
    }

    public Long getJobId() {
        return jobMaster.getJobId();
    }

    public long getEnqueueTimestamp() {
        return enqueueTimestamp;
    }

    public long getLastCheckTime() {
        return lastCheckTime;
    }

    public int getCheckTimes() {
        return checkTimes.get();
    }

    /**
     * The retained snapshot, whatever tag filter it was built under.
     *
     * <p>Prefer {@link #getLastSnapshot(Map)} when serving a request that carries tags: a snapshot
     * built under a different filter describes a different set of workers.
     */
    public PendingJobDiagnostic getLastSnapshot() {
        return lastSnapshot;
    }

    /**
     * The retained snapshot, but only when it was built under the same tag filter.
     *
     * <p>The scheduler records its snapshot with no tags, so reusing it for a tag-filtered request
     * answers with cluster-wide data: {@code blockingJobIds} comes from {@code
     * ResourceManager#getAssignedSlots(tags)}, which with an empty filter collects slot owners on
     * every worker, including pools the job can never be placed on. Returning {@code null} here
     * makes the caller recompute under the filter it was asked about.
     *
     * @param tags the tag filter the request carried; {@code null} is treated as no filter
     * @return the snapshot when its filter matches, otherwise {@code null}
     */
    public PendingJobDiagnostic getLastSnapshot(Map<String, String> tags) {
        PendingJobDiagnostic snapshot = lastSnapshot;
        if (snapshot == null) {
            return null;
        }
        Map<String, String> requested = tags == null ? Collections.emptyMap() : tags;
        Map<String, String> built = lastSnapshotTags;
        return requested.equals(built == null ? Collections.emptyMap() : built) ? snapshot : null;
    }

    public void recordSnapshot(PendingJobDiagnostic snapshot) {
        recordSnapshot(snapshot, Collections.emptyMap());
    }

    /**
     * Retains a snapshot together with the tag filter it was built under, so a later request can
     * tell whether it describes the workers that request is asking about.
     */
    public void recordSnapshot(PendingJobDiagnostic snapshot, Map<String, String> tags) {
        if (snapshot == null) {
            return;
        }
        this.lastSnapshot = snapshot;
        // Copied rather than stored as handed over: the caller's map is the servlet's parameter
        // map in the REST path, and it keeps mutating it after this returns.
        this.lastSnapshotTags = tags == null ? Collections.emptyMap() : new HashMap<>(tags);
        this.lastCheckTime = snapshot.getCheckTime();
        int current = this.checkTimes.incrementAndGet();
        snapshot.setCheckCount(current);
    }
}
