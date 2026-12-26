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

import org.apache.seatunnel.engine.server.diagnostic.PendingJobDiagnostic;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A retained pending-job snapshot describes the workers it was built from, so it may only be reused
 * for a request asking about the same ones.
 *
 * <p>{@code CoordinatorService.pendingJobSchedule} records its snapshot with no tag filter, while
 * {@code getPendingJobs} computes {@code clusterSnapshot} with the caller's filter. Reusing the
 * recorded snapshot for a tag-filtered request therefore answered with one half scoped and the
 * other cluster-wide. {@code blockingJobIds} shows it most clearly: {@code
 * PendingDiagnosticsCollector.collectBlockingJobs} resolves it through {@code
 * ResourceManager#getAssignedSlots(tags)}, which with an empty filter collects slot owners on every
 * worker -- so an operator inspecting one tagged pool was shown jobs holding slots in pools the
 * queried job can never be placed on.
 *
 * <p>These tests pin the reuse condition rather than the cluster behaviour, which is what makes the
 * regression reproducible without a multi-pool cluster.
 */
class PendingJobSnapshotTagScopeTest {

    private static PendingJobInfo pendingJobInfo() {
        JobMaster jobMaster = mock(JobMaster.class);
        when(jobMaster.getJobId()).thenReturn(7L);
        return new PendingJobInfo(PendingSourceState.SUBMIT, jobMaster);
    }

    private static PendingJobDiagnostic snapshot() {
        PendingJobDiagnostic diagnostic = new PendingJobDiagnostic();
        diagnostic.setJobId(7L);
        diagnostic.setCheckTime(System.currentTimeMillis());
        return diagnostic;
    }

    @Test
    void anUnfilteredSnapshotIsNotReusedForATagFilteredRequest() {
        // The regression: the scheduler records with no filter, and a request carrying tags used
        // to receive that snapshot unchanged.
        PendingJobInfo info = pendingJobInfo();
        info.recordSnapshot(snapshot(), Collections.emptyMap());

        Assertions.assertNull(
                info.getLastSnapshot(Collections.singletonMap("group", "etl")),
                "a snapshot built cluster-wide describes other workers than a tagged request asks about");
    }

    @Test
    void anUnfilteredSnapshotIsStillReusedForAnUnfilteredRequest() {
        // The common path -- an untagged poll -- must keep its cache, or every request would
        // recompute the diagnostics the scheduler already produced.
        PendingJobInfo info = pendingJobInfo();
        PendingJobDiagnostic recorded = snapshot();
        info.recordSnapshot(recorded, Collections.emptyMap());

        Assertions.assertSame(recorded, info.getLastSnapshot(Collections.emptyMap()));
        Assertions.assertSame(recorded, info.getLastSnapshot(null));
    }

    @Test
    void aSnapshotIsReusedForARequestWithTheSameFilter() {
        PendingJobInfo info = pendingJobInfo();
        PendingJobDiagnostic recorded = snapshot();
        info.recordSnapshot(recorded, Collections.singletonMap("group", "etl"));

        Assertions.assertSame(
                recorded, info.getLastSnapshot(Collections.singletonMap("group", "etl")));
    }

    @Test
    void aSnapshotIsNotReusedForADifferentFilter() {
        PendingJobInfo info = pendingJobInfo();
        info.recordSnapshot(snapshot(), Collections.singletonMap("group", "etl"));

        Assertions.assertNull(info.getLastSnapshot(Collections.singletonMap("group", "ml")));
        Assertions.assertNull(info.getLastSnapshot(Collections.emptyMap()));
    }

    @Test
    void theRecordedFilterIsCopiedSoLaterMutationCannotChangeIt() {
        // The REST path hands down the servlet's own parameter map, which it keeps mutating
        // (PendingJobsServlet.doGet removes jobId/limit/pretty from it). Storing the caller's map
        // as given would let those edits silently change what the snapshot claims to describe.
        PendingJobInfo info = pendingJobInfo();
        Map<String, String> tags = new HashMap<>();
        tags.put("group", "etl");
        PendingJobDiagnostic recorded = snapshot();
        info.recordSnapshot(recorded, tags);

        tags.put("group", "ml");
        tags.put("zone", "a");

        Assertions.assertSame(
                recorded,
                info.getLastSnapshot(Collections.singletonMap("group", "etl")),
                "the snapshot must still match the filter it was actually built under");
    }

    @Test
    void theSingleArgumentRecordKeepsItsNoFilterMeaning() {
        // Kept for callers that have no filter to report; it must mean "no filter", not
        // "unknown filter", or an untagged poll would stop reusing its own cache.
        PendingJobInfo info = pendingJobInfo();
        PendingJobDiagnostic recorded = snapshot();
        info.recordSnapshot(recorded);

        Assertions.assertSame(recorded, info.getLastSnapshot(Collections.emptyMap()));
        Assertions.assertNull(info.getLastSnapshot(Collections.singletonMap("group", "etl")));
    }

    @Test
    void theCheckCountContractIsUnchanged() {
        // getLastSnapshot(tags) returning null makes the caller recompute, and that path sets
        // checkCount from getCheckTimes(). Recording must keep incrementing it, or a recomputed
        // snapshot would report a count that never advanced.
        PendingJobInfo info = pendingJobInfo();
        PendingJobDiagnostic first = snapshot();
        info.recordSnapshot(first, Collections.emptyMap());
        Assertions.assertEquals(1, first.getCheckCount());
        Assertions.assertEquals(1, info.getCheckTimes());

        PendingJobDiagnostic second = snapshot();
        info.recordSnapshot(second, Collections.emptyMap());
        Assertions.assertEquals(2, second.getCheckCount());
        Assertions.assertEquals(2, info.getCheckTimes());
    }

    @Test
    void noSnapshotYieldsNullForEveryFilter() {
        PendingJobInfo info = pendingJobInfo();

        Assertions.assertNull(info.getLastSnapshot(Collections.emptyMap()));
        Assertions.assertNull(info.getLastSnapshot(Collections.singletonMap("group", "etl")));
        Assertions.assertNull(info.getLastSnapshot());
    }
}
