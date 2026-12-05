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
import org.apache.seatunnel.engine.cluster.membership.WorkerMembershipListener;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LeaseWorkerMembershipTest {

    private static final long MILLIS = 1_000_000L;

    private final AtomicLong now = new AtomicLong(0L);
    private final WorkerLeaseManager leases =
            new WorkerLeaseManager(new WorkerLeaseConfig(60_000L, 0.8d, 2, 1_000L), now::get);
    private final LeaseWorkerMembership membership = new LeaseWorkerMembership(leases);
    private final RecordingListener listener = new RecordingListener();

    @Test
    void publishesJoinOnlyForNewOrReplacedProcesses() {
        membership.addListener(listener);

        membership.register("w1", "process-1", "host-a:5801");
        membership.register("w1", "process-1", "host-a:5801");

        assertEquals(List.of("join:process-1"), listener.events);

        membership.register("w1", "process-2", "host-a:5801");

        assertEquals(
                List.of("join:process-1", "leave:process-1", "join:process-2"), listener.events);
        assertTrue(membership.member("w1").isPresent());
        assertEquals("process-2", membership.member("w1").get().getProcessInstanceId());
        assertEquals(1, membership.members().size());
    }

    @Test
    void publishesLeaveWhenTransportFailuresFenceAWorker() {
        membership.addListener(listener);
        membership.register("w1", "process-1", "host-a:5801");

        assertFalse(membership.reportRpcFailure("w1", "process-1", 1L));
        assertTrue(membership.reportRpcFailure("w1", "process-1", 1L));

        assertEquals(List.of("join:process-1", "leave:process-1"), listener.events);
        assertFalse(membership.member("w1").isPresent());
    }

    @Test
    void publishesLeaveOnLeaseExpiry() {
        membership.addListener(listener);
        membership.register("w1", "process-1", "host-a:5801");
        now.addAndGet(61_000L * MILLIS);

        assertEquals(1, membership.expireLeases());
        assertEquals(0, membership.expireLeases());

        assertEquals(List.of("join:process-1", "leave:process-1"), listener.events);
    }

    @Test
    void removesListeners() {
        membership.addListener(listener);
        assertTrue(membership.removeListener(listener));

        membership.register("w1", "process-1", "host-a:5801");

        assertTrue(listener.events.isEmpty());
    }

    private static final class RecordingListener implements WorkerMembershipListener {

        private final List<String> events = new ArrayList<>();

        @Override
        public void onWorkerJoined(WorkerMember member) {
            events.add("join:" + member.getProcessInstanceId());
        }

        @Override
        public void onWorkerLeft(WorkerMember member, String reason) {
            events.add("leave:" + member.getProcessInstanceId());
        }
    }
}
