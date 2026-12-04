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

package org.apache.seatunnel.engine.cluster.lease;

import org.apache.seatunnel.engine.cluster.membership.WorkerMember;
import org.apache.seatunnel.engine.cluster.metadata.MetadataSnapshot;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerLeaseManagerTest {

    private static final long MILLIS = 1_000_000L;

    private final AtomicLong now = new AtomicLong(0L);
    private final WorkerLeaseManager leases = new WorkerLeaseManager(config(), now::get);

    private static WorkerLeaseConfig config() {
        return new WorkerLeaseConfig(60_000L, 0.8d, 2, 1_000L);
    }

    @Test
    void registersAndRenewsAWorker() {
        WorkerLeaseManager.RegistrationResult registration =
                leases.register("w1", "process-1", "host-a:5801");

        assertTrue(registration.isAccepted());
        assertEquals(1L, registration.getEpoch());
        assertNull(registration.getReplacedProcessInstanceId());
        assertEquals(1, leases.activeMembers().size());

        now.addAndGet(30_000L * MILLIS);
        assertTrue(leases.heartbeat("w1", "process-1", 1L).isAccepted());

        now.addAndGet(50_000L * MILLIS);
        assertTrue(leases.expireLeases().isEmpty());
        assertEquals(1, leases.activeMembers().size());
    }

    @Test
    void fencesAnExpiredLeaseOnlyOnce() {
        leases.register("w1", "process-1", "host-a:5801");
        now.addAndGet(61_000L * MILLIS);

        List<WorkerLeaseManager.LeaseExpiry> expired = leases.expireLeases();

        assertEquals(1, expired.size());
        assertEquals(WorkerLeaseManager.ExpiryReason.LEASE_EXPIRED, expired.get(0).getReason());
        assertEquals("process-1", expired.get(0).getMember().getProcessInstanceId());
        assertTrue(leases.expireLeases().isEmpty());
        assertTrue(leases.activeMembers().isEmpty());
        assertFalse(leases.heartbeat("w1", "process-1", 1L).isAccepted());
    }

    @Test
    void replacesAProcessInstanceImmediately() {
        leases.register("w1", "process-1", "host-a:5801");

        WorkerLeaseManager.RegistrationResult replacement =
                leases.register("w1", "process-2", "host-a:5801");

        assertTrue(replacement.isAccepted());
        assertEquals(2L, replacement.getEpoch());
        assertEquals("process-1", replacement.getReplacedProcessInstanceId());
        assertFalse(leases.heartbeat("w1", "process-1", 1L).isAccepted());

        WorkerMember member = leases.activeMembers().iterator().next();
        assertEquals("process-2", member.getProcessInstanceId());
    }

    @Test
    void rejectsAFencedProcessThatReturnsUnchanged() {
        leases.register("w1", "process-1", "host-a:5801");
        leases.leave("w1");

        WorkerLeaseManager.RegistrationResult retry =
                leases.register("w1", "process-1", "host-a:5801");

        assertFalse(retry.isAccepted());
        assertTrue(retry.getRejectionReason().contains("fenced"));

        assertTrue(leases.register("w1", "process-2", "host-a:5801").isAccepted());
    }

    @Test
    void fencesAfterTheRpcFailureThreshold() {
        leases.register("w1", "process-1", "host-a:5801");

        assertFalse(leases.reportRpcFailure("w1", "process-1", 1L).isPresent());
        WorkerLeaseManager.LeaseExpiry expiry =
                leases.reportRpcFailure("w1", "process-1", 1L)
                        .orElseThrow(() -> new AssertionError("expected an expiry"));

        assertEquals(WorkerLeaseManager.ExpiryReason.RPC_FAILURE_THRESHOLD, expiry.getReason());
        assertFalse(leases.reportRpcFailure("w1", "process-1", 1L).isPresent());
    }

    @Test
    void ignoresFailuresFromAStaleProcessOrEpoch() {
        leases.register("w1", "process-1", "host-a:5801");

        assertFalse(leases.reportRpcFailure("w1", "process-2", 1L).isPresent());
        assertFalse(leases.reportRpcFailure("w1", "process-1", 2L).isPresent());
        assertEquals(0, leases.worker("w1").get().getConsecutiveRpcFailures());
    }

    @Test
    void restoresCommittedMembershipAndContinuesEpochs() {
        WorkerLeaseManager restored = new WorkerLeaseManager(config(), now::get);
        restored.restore(
                Collections.singletonList(
                        new MetadataSnapshot.WorkerEntry(
                                "w1", "process-1", 5, "host-a:5801", false, null)));

        assertTrue(restored.heartbeat("w1", "process-1", 5L).isAccepted());
        assertEquals(6L, restored.register("w1", "process-2", "host-a:5801").getEpoch());
        assertEquals(1, restored.activeMembers().size());
    }

    @Test
    void reportsTheCurrentEpochOnStaleHeartbeats() {
        leases.register("w1", "process-1", "host-a:5801");
        leases.register("w1", "process-2", "host-a:5801");

        WorkerLeaseManager.HeartbeatResult stale = leases.heartbeat("w1", "process-1", 1L);

        assertFalse(stale.isAccepted());
        assertEquals(2L, stale.getCurrentEpoch());
    }
}
