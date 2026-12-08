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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LocalWorkerAgentTest {

    @TempDir Path tempDir;

    private Path stateDir;
    private Path logRoot;

    @BeforeEach
    void setUp() {
        stateDir = tempDir.resolve("state");
        logRoot = tempDir.resolve("logs");
    }

    @Test
    void launchIsolatesLogsAndReportsTheProcess() throws Exception {
        FakeLauncher launcher = new FakeLauncher();
        LocalWorkerAgent agent = agent(launcher, 2);

        agent.launch(new WorkerLaunchRequest(7, "7-1", 2048, 1, 2));

        List<WorkerProcessInfo> processes = agent.processes();
        assertEquals(1, processes.size());
        assertEquals("7-1", processes.get(0).getResourceId());
        assertEquals(7, processes.get(0).getOwnerJobId());
        assertEquals(4242, processes.get(0).getPid());
        assertTrue(Files.isDirectory(logRoot.resolve("7").resolve("7-1")));
        assertTrue(Files.exists(stateDir.resolve("processes.state")));
        assertEquals(1, launcher.launched.size());
    }

    @Test
    void terminateStopsTheProcessAndDropsTheRecord() throws Exception {
        FakeLauncher launcher = new FakeLauncher();
        LocalWorkerAgent agent = agent(launcher, 2);
        agent.launch(new WorkerLaunchRequest(7, "7-1", 2048, 1, 2));

        agent.terminate("7-1");

        assertTrue(launcher.launched.get(0).destroyed.get());
        assertTrue(agent.processes().isEmpty());
        assertTrue(readStateFile().isEmpty());
        assertFalse(Files.exists(logRoot.resolve("7").resolve("7-1")));
        assertFalse(Files.exists(logRoot.resolve("7")));
        agent.terminate("7-1");
    }

    @Test
    void assignsAPortFromTheConfiguredRangeAndRecordsIt() throws Exception {
        int port = freePort();
        FakeLauncher launcher = new FakeLauncher();
        LocalWorkerAgent agent =
                new LocalWorkerAgent("host-1", launcher, stateDir, logRoot, 2, port + "-" + port);

        agent.launch(new WorkerLaunchRequest(7, "7-1", 2048, 1, 2));

        assertEquals(port, launcher.launchedRequests.get(0).getRpcPort());
        assertEquals(port, Integer.parseInt(readStateFile().get(0).split("\t")[3]));
        agent.terminate("7-1");
    }

    @Test
    void recoverAdoptsThePortOfARunningWorker() throws Exception {
        int port = freePort();
        Files.createDirectories(stateDir);
        long livePid = ProcessHandle.current().pid();
        Files.write(
                stateDir.resolve("processes.state"),
                java.util.Collections.singletonList("7-1\t7\t" + livePid + "\t" + port),
                StandardCharsets.UTF_8);

        LocalWorkerAgent agent =
                new LocalWorkerAgent(
                        "host-1", new FakeLauncher(), stateDir, logRoot, 2, port + "-" + port);
        agent.recover();

        assertEquals(1, agent.processes().size());
        IllegalStateException failure =
                assertThrows(
                        IllegalStateException.class,
                        () -> agent.launch(new WorkerLaunchRequest(7, "7-2", 2048, 1, 2)));
        assertTrue(failure.getMessage().contains("No free port"));
    }

    @Test
    void releasesTheLaunchPermitWhenNoPortIsAvailable() throws Exception {
        int port = freePort();
        FakeLauncher launcher = new FakeLauncher();
        LocalWorkerAgent agent =
                new LocalWorkerAgent("host-1", launcher, stateDir, logRoot, 1, port + "-" + port);
        agent.launch(new WorkerLaunchRequest(7, "7-1", 2048, 1, 2));

        assertThrows(
                IllegalStateException.class,
                () -> agent.launch(new WorkerLaunchRequest(7, "7-2", 2048, 1, 2)));

        agent.terminate("7-1");
        agent.launch(new WorkerLaunchRequest(7, "7-3", 2048, 1, 2));

        assertEquals(2, launcher.launchedRequests.size());
        assertEquals(port, launcher.launchedRequests.get(1).getRpcPort());
        agent.terminate("7-3");
    }

    @Test
    void rejectsAPortRangeThatCannotBeParsed() {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new LocalWorkerAgent(
                                "host-1", new FakeLauncher(), stateDir, logRoot, 2, "not-a-port"));
    }

    @Test
    void dropsProcessesThatExited() throws Exception {
        FakeLauncher launcher = new FakeLauncher();
        LocalWorkerAgent agent = agent(launcher, 2);
        agent.launch(new WorkerLaunchRequest(7, "7-1", 2048, 1, 2));

        launcher.launched.get(0).alive.set(false);

        assertTrue(agent.processes().isEmpty());
        assertTrue(readStateFile().isEmpty());
    }

    @Test
    void boundsConcurrentLaunchesOnOneHost() throws Exception {
        BlockingLauncher launcher = new BlockingLauncher();
        LocalWorkerAgent agent = agent(launcher, 1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> first =
                    executor.submit(
                            () -> agent.launch(new WorkerLaunchRequest(7, "7-1", 2048, 1, 2)));
            assertTrue(launcher.entered.await(5, TimeUnit.SECONDS));

            IllegalStateException failure =
                    assertThrows(
                            IllegalStateException.class,
                            () -> agent.launch(new WorkerLaunchRequest(7, "7-2", 2048, 1, 2)));
            assertTrue(failure.getMessage().contains("concurrent worker launches"));

            launcher.release.countDown();
            first.get(5, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void recoversLiveRecordedProcessesWithoutKillingThem() throws Exception {
        Files.createDirectories(stateDir);
        long livePid = ProcessHandle.current().pid();
        Files.write(
                stateDir.resolve("processes.state"),
                java.util.Arrays.asList("7-1\t7\t" + livePid, "7-2\t7\t2147483646"),
                StandardCharsets.UTF_8);

        LocalWorkerAgent agent = agent(new FakeLauncher(), 2);
        agent.recover();

        List<WorkerProcessInfo> processes = agent.processes();
        assertEquals(1, processes.size());
        assertEquals("7-1", processes.get(0).getResourceId());
        assertEquals(livePid, processes.get(0).getPid());
        assertEquals(1, readStateFile().size());
        assertFalse(readStateFile().get(0).contains("7-2"));
    }

    private LocalWorkerAgent agent(WorkerProcessLauncher launcher, int maxConcurrentLaunches) {
        return new LocalWorkerAgent("host-1", launcher, stateDir, logRoot, maxConcurrentLaunches);
    }

    private List<String> readStateFile() throws IOException {
        return Files.readAllLines(stateDir.resolve("processes.state"), StandardCharsets.UTF_8);
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static final class FakeLauncher implements WorkerProcessLauncher {

        private final List<FakeProcess> launched = new java.util.ArrayList<>();
        private final List<WorkerLaunchRequest> launchedRequests = new java.util.ArrayList<>();

        @Override
        public LaunchedWorkerProcess launch(
                WorkerLaunchRequest request, Path stdoutFile, Path stderrFile) {
            assertTrue(Files.isDirectory(stdoutFile.getParent()));
            launchedRequests.add(request);
            FakeProcess process = new FakeProcess(4242L);
            launched.add(process);
            return process;
        }
    }

    private static final class BlockingLauncher implements WorkerProcessLauncher {

        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        @Override
        public LaunchedWorkerProcess launch(
                WorkerLaunchRequest request, Path stdoutFile, Path stderrFile) {
            entered.countDown();
            try {
                if (!release.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("test did not release the launch");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            return new FakeProcess(4243L);
        }
    }

    private static final class FakeProcess implements LaunchedWorkerProcess {

        private final long pid;
        private final AtomicBoolean alive = new AtomicBoolean(true);
        private final AtomicBoolean destroyed = new AtomicBoolean();

        private FakeProcess(long pid) {
            this.pid = pid;
        }

        @Override
        public long pid() {
            return pid;
        }

        @Override
        public boolean isAlive() {
            return alive.get();
        }

        @Override
        public void destroy() {
            destroyed.set(true);
            alive.set(false);
        }
    }
}
