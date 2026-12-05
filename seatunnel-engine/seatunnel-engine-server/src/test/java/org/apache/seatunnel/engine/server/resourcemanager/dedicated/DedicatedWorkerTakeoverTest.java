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

import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceEventHandler;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceID;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DedicatedWorkerTakeoverTest {

    private static final WorkerSpecification SPEC = new WorkerSpecification(2048, 1, 2);

    @Test
    void claimsReportedWorkersAndRecordsThemInTheLedger() {
        FakeDriver driver = new FakeDriver("7-1", "7-2");
        DedicatedHostAllocator allocator = allocator();
        DedicatedWorkerTakeover<ResourceID> takeover = takeover(0);

        DedicatedWorkerTakeover.Result<ResourceID> result =
                takeover.takeOver(driver, () -> report("host-1", "7-1", "7-2"), 2, allocator, SPEC);

        assertEquals(2, result.getAdopted().size());
        assertTrue(result.getReleased().isEmpty());
        assertEquals(0, result.getMissing());
        assertEquals(2, driver.adopted.size());
        assertEquals(2, allocator.workerCount(7));
        assertEquals(4096L, allocator.allocatedMemoryMb("host-1"));
    }

    @Test
    void releasesWorkersBeyondTheExpectedCount() {
        FakeDriver driver = new FakeDriver("7-1", "7-2", "7-3");
        DedicatedHostAllocator allocator = allocator();
        DedicatedWorkerTakeover<ResourceID> takeover = takeover(0);

        DedicatedWorkerTakeover.Result<ResourceID> result =
                takeover.takeOver(
                        driver, () -> report("host-1", "7-1", "7-2", "7-3"), 2, allocator, SPEC);

        assertEquals(2, result.getAdopted().size());
        assertEquals(Collections.singletonList(new ResourceID("7-3")), result.getReleased());
        assertEquals(Collections.singletonList(new ResourceID("7-3")), driver.released);
        assertEquals(0, result.getMissing());
        assertEquals(2, allocator.workerCount(7));
    }

    @Test
    void countsEveryWorkerAsMissingWhenNoAgentAnswers() {
        FakeDriver driver = new FakeDriver("7-1", "7-2");
        DedicatedWorkerTakeover<ResourceID> takeover = takeover(0);

        DedicatedWorkerTakeover.Result<ResourceID> result =
                takeover.takeOver(driver, Collections::emptyMap, 2, null, null);

        assertTrue(result.getAdopted().isEmpty());
        assertEquals(2, result.getMissing());
        assertTrue(driver.released.isEmpty());
    }

    @Test
    void ignoresWorkersTheAgentNoLongerReports() {
        FakeDriver driver = new FakeDriver("7-1");
        DedicatedWorkerTakeover<ResourceID> takeover = takeover(0);

        DedicatedWorkerTakeover.Result<ResourceID> result =
                takeover.takeOver(driver, () -> report("host-1", "7-1", "7-9"), 2, null, null);

        assertEquals(Collections.singletonList(new ResourceID("7-1")), result.getAdopted());
        assertEquals(1, result.getMissing());
        assertTrue(driver.released.isEmpty());
    }

    @Test
    void waitsForTheFirstReportWithinTheGracePeriod() throws Exception {
        FakeDriver driver = new FakeDriver("7-1");
        AtomicInteger polls = new AtomicInteger();
        DedicatedWorkerTakeover<ResourceID> takeover = takeover(500);

        DedicatedWorkerTakeover.Result<ResourceID> result =
                takeover.takeOver(
                        driver,
                        () ->
                                polls.incrementAndGet() < 3
                                        ? Collections.emptyMap()
                                        : report("host-1", "7-1"),
                        1,
                        null,
                        null);

        assertEquals(1, result.getAdopted().size());
        assertEquals(0, result.getMissing());
        assertTrue(polls.get() >= 3);
    }

    private static DedicatedWorkerTakeover<ResourceID> takeover(long graceMillis) {
        return new DedicatedWorkerTakeover<>(7, "job 7", graceMillis, 10);
    }

    private static DedicatedHostAllocator allocator() {
        DedicatedHostAllocator allocator = new DedicatedHostAllocator();
        allocator.registerHost("host-1", 16384);
        return allocator;
    }

    private static Map<String, List<ResourceID>> report(String hostId, String... resourceIds) {
        List<ResourceID> workers = new ArrayList<>(resourceIds.length);
        for (String resourceId : resourceIds) {
            workers.add(new ResourceID(resourceId));
        }
        Map<String, List<ResourceID>> report = new LinkedHashMap<>();
        report.put(hostId, workers);
        return report;
    }

    /** Driver double that owns the members of {@code live}. */
    private static final class FakeDriver implements HostAwareResourceManagerDriver<ResourceID> {

        private final Set<String> live = new LinkedHashSet<>();
        private final List<ResourceID> adopted = new ArrayList<>();
        private final List<ResourceID> released = new ArrayList<>();

        private FakeDriver(String... resourceIds) {
            live.addAll(Arrays.asList(resourceIds));
        }

        @Override
        public void initialize(
                ResourceEventHandler<ResourceID> resourceEventHandler,
                ScheduledExecutorService mainThreadExecutor,
                Executor ioExecutor,
                Supplier<String> masterAddress) {}

        @Override
        public CompletableFuture<ResourceID> requestWorker(WorkerSpecification specification) {
            throw new AssertionError("Takeover must not launch workers");
        }

        @Override
        public CompletableFuture<ResourceID> requestWorker(
                WorkerSpecification specification, String hostId) {
            throw new AssertionError("Takeover must not launch workers");
        }

        @Override
        public Set<ResourceID> adoptWorkers(String hostId, Collection<ResourceID> workers) {
            Set<ResourceID> accepted = new LinkedHashSet<>();
            for (ResourceID worker : workers) {
                if (live.contains(worker.getResourceIdString())) {
                    accepted.add(worker);
                    adopted.add(worker);
                }
            }
            return accepted;
        }

        @Override
        public CompletableFuture<Void> releaseWorker(ResourceID worker) {
            released.add(worker);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close() {}
    }
}
