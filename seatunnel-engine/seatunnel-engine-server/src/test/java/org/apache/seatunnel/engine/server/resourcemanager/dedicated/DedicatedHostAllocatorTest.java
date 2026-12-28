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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated;

import org.apache.seatunnel.engine.common.config.server.DedicatedWorkerConfig;
import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDriver;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.ProcessResourceManagerDriver;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceID;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DedicatedHostAllocatorTest {

    private static final WorkerSpecification WORKER = new WorkerSpecification(2048, 1, 2);

    @Test
    void spreadsAJobsFirstWorkersAcrossHosts() {
        DedicatedHostAllocator allocator = allocator(3, 8192);

        DedicatedHostAllocator.Reservation first = allocator.reserve(1, WORKER, null);
        DedicatedHostAllocator.Reservation second = allocator.reserve(1, WORKER, null);
        DedicatedHostAllocator.Reservation third = allocator.reserve(1, WORKER, null);

        assertEquals(
                3,
                new HashSet<>(
                                Arrays.asList(
                                        first.getHostId(), second.getHostId(), third.getHostId()))
                        .size());
        assertEquals(3, allocator.workerCount(1));
    }

    @Test
    void stacksWorkersWhenHostsRunOut() {
        DedicatedHostAllocator allocator = allocator(2, 8192);

        allocator.reserve(1, WORKER, null);
        allocator.reserve(1, WORKER, null);
        DedicatedHostAllocator.Reservation third = allocator.reserve(1, WORKER, null);

        assertNotNull(third);
        assertEquals(2, allocator.allocatedMemoryMb("host-1") / 2048);
        assertEquals(1, allocator.allocatedMemoryMb("host-2") / 2048);
    }

    @Test
    void refusesToExceedHostCapacity() {
        DedicatedHostAllocator allocator = new DedicatedHostAllocator();
        allocator.registerHost("host-1", 4096);

        assertNotNull(allocator.reserve(1, WORKER, null));
        assertNotNull(allocator.reserve(1, WORKER, null));
        assertNull(allocator.reserve(1, WORKER, null));
        assertEquals(4096, allocator.allocatedMemoryMb("host-1"));
    }

    @Test
    void pendingWorkersCountTowardsCapacityAndJobCount() {
        DedicatedHostAllocator allocator = new DedicatedHostAllocator();
        allocator.registerHost("host-1", 4096);

        DedicatedHostAllocator.Reservation pending = allocator.reserve(7, WORKER, null);

        assertEquals(1, allocator.workerCount(7));
        assertEquals(2048, allocator.allocatedMemoryMb("host-1"));
        assertNull(pending.getResourceId());
    }

    @Test
    void prefersHostWithFewestWorkersOfTheSameJobThenLeastMemory() {
        DedicatedHostAllocator allocator = allocator(2, 8192);
        allocator.reserve(1, WORKER, null); // host-1
        allocator.reserve(2, WORKER, null); // host-1, different job
        allocator.confirm(allocator.reserve(2, WORKER, null), "job-2-worker-2"); // host-2

        DedicatedHostAllocator.Reservation next = allocator.reserve(1, WORKER, null);

        assertEquals("host-2", next.getHostId());
        assertEquals(2, allocator.workerCount(1));
    }

    @Test
    void honorsEligibleHostFilter() {
        DedicatedHostAllocator allocator = allocator(3, 8192);

        DedicatedHostAllocator.Reservation reservation =
                allocator.reserve(1, WORKER, Collections.singletonList("host-2"));

        assertEquals("host-2", reservation.getHostId());
        assertNull(allocator.reserve(1, WORKER, Collections.singletonList("missing-host")));
    }

    @Test
    void releaseAllReclaimsEveryWorkerOfAJob() {
        DedicatedHostAllocator allocator = allocator(2, 8192);
        allocator.reserve(1, WORKER, null);
        allocator.reserve(1, WORKER, null);
        allocator.reserve(2, WORKER, null);

        assertEquals(2, allocator.releaseAll(1));
        assertEquals(0, allocator.workerCount(1));
        assertEquals(1, allocator.workerCount(2));
        assertEquals(0, allocator.releaseAll(1));
    }

    @Test
    void releasingOneReservationFreesCapacity() {
        DedicatedHostAllocator allocator = new DedicatedHostAllocator();
        allocator.registerHost("host-1", 2048);
        DedicatedHostAllocator.Reservation reservation = allocator.reserve(1, WORKER, null);
        assertNull(allocator.reserve(1, WORKER, null));

        assertTrue(allocator.release(reservation.getReservationId()));

        assertNotNull(allocator.reserve(1, WORKER, null));
    }

    @Test
    void releasingAConfirmedWorkerFreesItsCapacity() {
        DedicatedHostAllocator allocator = new DedicatedHostAllocator();
        allocator.registerHost("host-1", 4096);
        DedicatedHostAllocator.Reservation exited = allocator.reserve(1, WORKER, null);
        allocator.confirm(exited, "worker-1");
        allocator.reserve(1, WORKER, null);
        assertNull(allocator.reserve(1, WORKER, null));

        assertTrue(allocator.releaseByResourceId("worker-1"));

        assertEquals(2048, allocator.allocatedMemoryMb("host-1"));
        assertNotNull(allocator.reserve(1, WORKER, null));
        assertFalse(allocator.releaseByResourceId("missing-worker"));
        assertFalse(allocator.releaseByResourceId(null));
    }

    @Test
    void unregisteringHostDropsItsReservations() {
        DedicatedHostAllocator allocator = allocator(1, 8192);
        allocator.reserve(1, WORKER, null);

        assertEquals(1, allocator.unregisterHost("host-1"));

        assertEquals(0, allocator.workerCount(1));
        assertTrue(allocator.hosts().isEmpty());
    }

    @Test
    void reconcileDropsLostConfirmedWorkersButKeepsPendingLaunches() {
        DedicatedHostAllocator allocator = new DedicatedHostAllocator();
        allocator.registerHost("host-1", 8192);
        DedicatedHostAllocator.Reservation running = allocator.reserve(1, WORKER, null);
        allocator.confirm(running, "worker-running");
        DedicatedHostAllocator.Reservation launching = allocator.reserve(1, WORKER, null);

        assertEquals(0, allocator.reconcile("host-1", Collections.singleton("worker-running")));
        assertEquals(1, allocator.reconcile("host-1", Collections.emptySet()));
        assertEquals(1, allocator.workerCount(1));
        allocator.confirm(launching, "worker-launching");
        assertEquals(1, allocator.reconcile("host-1", Collections.emptySet()));
        assertEquals(0, allocator.workerCount(1));
    }

    @Test
    void runtimeSharesOneLedgerAndCreatesAProcessDriverPerJob() {
        DedicatedWorkerRuntime runtime =
                new DedicatedWorkerRuntime(host -> Optional.empty(), config(), 1000);
        runtime.registerHost("host-1", 8192);
        assertEquals(Collections.singleton("host-1"), runtime.getAllocator().hosts());

        ResourceManagerDriver<ResourceID> first = runtime.driverFactory().create(1);
        ResourceManagerDriver<ResourceID> second = runtime.driverFactory().create(2);

        assertTrue(first instanceof ProcessResourceManagerDriver);
        assertTrue(second instanceof ProcessResourceManagerDriver);
        assertTrue(first != second, "every job must get its own driver");

        assertEquals(0, runtime.unregisterHost("host-1"));
        assertTrue(runtime.getAllocator().hosts().isEmpty());
    }

    private static DedicatedWorkerConfig config() {
        return DedicatedWorkerConfig.builder()
                .defaultMemoryMb(2048)
                .defaultCpuCores(1)
                .defaultSlots(2)
                .startupTimeoutMillis(5000)
                .maxConcurrentLaunchesPerHost(2)
                .portRange("0")
                .restartBackoffMillis(10L)
                .restartBackoffMaxMillis(20L)
                .maxConsecutiveStartupFailures(3)
                .build();
    }

    private static DedicatedHostAllocator allocator(int hostCount, int memoryMb) {
        DedicatedHostAllocator allocator = new DedicatedHostAllocator();
        for (int index = 1; index <= hostCount; index++) {
            allocator.registerHost("host-" + index, memoryMb);
        }
        return allocator;
    }
}
