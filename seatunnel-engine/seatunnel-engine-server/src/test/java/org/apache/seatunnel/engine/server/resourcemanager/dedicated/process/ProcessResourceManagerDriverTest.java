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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated.process;

import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceEventHandler;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProcessResourceManagerDriverTest {

    private static final WorkerSpecification SPEC = new WorkerSpecification(2048, 1, 2);

    private final ScheduledExecutorService scheduler =
            Executors.newScheduledThreadPool(1, runnable -> new Thread(runnable, "driver-test"));

    @AfterEach
    void tearDown() {
        scheduler.shutdownNow();
    }

    @Test
    void launchesOnTheChosenHostAndTracksTheWorker() throws Exception {
        FakeAgent agent = new FakeAgent();
        ProcessResourceManagerDriver driver = driver("host-1", agent, new RecordingHandler(), 0);

        ResourceID worker = driver.requestWorker(SPEC, "host-1").get(5, TimeUnit.SECONDS);

        assertEquals("42-1", worker.getResourceIdString());
        assertEquals(1, driver.ownedWorkers());
        assertEquals(1, agent.launches.size());
        assertEquals(2048, agent.launches.get(0).getMemoryMb());
        assertEquals(2, agent.launches.get(0).getSlots());
        assertEquals(42, agent.launches.get(0).getJobId());
    }

    @Test
    void failsWhenNoAgentServesTheHost() {
        ProcessResourceManagerDriver driver =
                driver("host-1", new FakeAgent(), new RecordingHandler(), 0);

        Exception failure =
                assertThrows(
                        Exception.class,
                        () -> driver.requestWorker(SPEC, "host-2").get(5, TimeUnit.SECONDS));
        assertTrue(rootMessage(failure).contains("No worker agent is registered"));
    }

    @Test
    void refusesToLaunchWithoutAHost() {
        ProcessResourceManagerDriver driver =
                driver("host-1", new FakeAgent(), new RecordingHandler(), 0);

        Exception failure =
                assertThrows(
                        Exception.class, () -> driver.requestWorker(SPEC).get(5, TimeUnit.SECONDS));
        assertTrue(rootMessage(failure).contains("placement ledger"));
    }

    @Test
    void reportsAWorkerThatDisappearedFromTheAgent() throws Exception {
        FakeAgent agent = new FakeAgent();
        RecordingHandler handler = new RecordingHandler();
        ProcessResourceManagerDriver driver = driver("host-1", agent, handler, 20);
        ResourceID worker = driver.requestWorker(SPEC, "host-1").get(5, TimeUnit.SECONDS);

        agent.running = false;

        assertTrue(handler.terminated.await(5, TimeUnit.SECONDS));
        assertEquals(worker.getResourceIdString(), handler.terminatedIds.get(0));
        assertEquals(0, driver.ownedWorkers());
    }

    @Test
    void releaseTerminatesAndStopsReportingTheWorker() throws Exception {
        FakeAgent agent = new FakeAgent();
        RecordingHandler handler = new RecordingHandler();
        ProcessResourceManagerDriver driver = driver("host-1", agent, handler, 20);
        ResourceID worker = driver.requestWorker(SPEC, "host-1").get(5, TimeUnit.SECONDS);

        driver.releaseWorker(worker).get(5, TimeUnit.SECONDS);
        Thread.sleep(100L);

        assertEquals(Collections.singletonList("42-1"), agent.terminated);
        assertEquals(0, driver.ownedWorkers());
        assertTrue(handler.terminatedIds.isEmpty());
    }

    @Test
    void closeReclaimsEveryWorker() throws Exception {
        FakeAgent agent = new FakeAgent();
        ProcessResourceManagerDriver driver = driver("host-1", agent, new RecordingHandler(), 0);
        driver.requestWorker(SPEC, "host-1").get(5, TimeUnit.SECONDS);
        driver.requestWorker(SPEC, "host-1").get(5, TimeUnit.SECONDS);

        driver.close();

        assertEquals(2, agent.terminated.size());
        assertEquals(0, driver.ownedWorkers());
    }

    @Test
    void adoptsOnlyWorkersTheAgentStillReports() throws Exception {
        FakeAgent agent = new FakeAgent();
        agent.launch(new WorkerLaunchRequest(42, "42-1", 2048, 1, 2));
        ProcessResourceManagerDriver driver = driver("host-1", agent, new RecordingHandler(), 0);

        Set<ResourceID> adopted =
                driver.adoptWorkers(
                        "host-1", Arrays.asList(new ResourceID("42-1"), new ResourceID("42-9")));

        assertEquals(Collections.singleton(new ResourceID("42-1")), adopted);
        assertEquals(1, driver.ownedWorkers());
        assertTrue(
                driver.adoptWorkers("host-1", Collections.singleton(new ResourceID("42-1")))
                        .isEmpty());

        driver.releaseWorker(new ResourceID("42-1")).get(5, TimeUnit.SECONDS);

        assertEquals(Collections.singletonList("42-1"), agent.terminated);
        assertEquals(0, driver.ownedWorkers());
    }

    @Test
    void adoptsNothingWhenNoAgentServesTheHost() {
        ProcessResourceManagerDriver driver =
                driver("host-1", new FakeAgent(), new RecordingHandler(), 0);

        assertTrue(
                driver.adoptWorkers("host-2", Collections.singleton(new ResourceID("42-1")))
                        .isEmpty());
        assertEquals(0, driver.ownedWorkers());
    }

    private ProcessResourceManagerDriver driver(
            String hostId, WorkerAgent agent, RecordingHandler handler, long pollIntervalMillis) {
        WorkerAgentRegistry registry =
                requested -> hostId.equals(requested) ? Optional.of(agent) : Optional.empty();
        ProcessResourceManagerDriver driver =
                new ProcessResourceManagerDriver(42, registry, pollIntervalMillis);
        driver.initialize(handler, scheduler, Runnable::run, () -> "127.0.0.1:5801");
        return driver;
    }

    private static String rootMessage(Throwable failure) {
        Throwable current = failure;
        while (current.getCause() != null) {
            current = current.getCause();
        }
        return current.getMessage();
    }

    private static final class RecordingHandler implements ResourceEventHandler<ResourceID> {

        private final CountDownLatch terminated = new CountDownLatch(1);
        private final List<String> terminatedIds = new CopyOnWriteArrayList<>();

        @Override
        public void onWorkerTerminated(ResourceID worker, String diagnostics) {
            terminatedIds.add(worker.getResourceIdString());
            terminated.countDown();
        }

        @Override
        public void onError(Throwable exception) {
            throw new AssertionError("Unexpected driver error", exception);
        }
    }

    private static final class FakeAgent implements WorkerAgent {

        private final List<WorkerLaunchRequest> launches = new ArrayList<>();
        private final List<String> terminated = new CopyOnWriteArrayList<>();
        private volatile boolean running = true;

        @Override
        public void launch(WorkerLaunchRequest request) {
            launches.add(request);
        }

        @Override
        public void terminate(String resourceId) {
            terminated.add(resourceId);
        }

        @Override
        public List<WorkerProcessInfo> processes() {
            if (!running) {
                return Collections.emptyList();
            }
            List<WorkerProcessInfo> processes = new ArrayList<>();
            for (WorkerLaunchRequest launch : launches) {
                if (!terminated.contains(launch.getResourceId())) {
                    processes.add(
                            new WorkerProcessInfo(
                                    launch.getResourceId(),
                                    launch.getJobId(),
                                    1000L,
                                    WorkerProcessInfo.State.RUNNING));
                }
            }
            return processes;
        }
    }
}
