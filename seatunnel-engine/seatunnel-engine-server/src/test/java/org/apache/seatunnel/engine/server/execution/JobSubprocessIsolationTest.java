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

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSourceSplit;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.TestUtils;
import org.apache.seatunnel.engine.server.checkpoint.ActionState;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotRequestId;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.seatunnel.api.common.metrics.MetricNames.SOURCE_RECEIVED_COUNT;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Run the real Zeta server outside Surefire so the test can also simulate abrupt worker loss. */
@Slf4j
class JobSubprocessIsolationTest {
    @Test
    void isolatesJobsAndExitsOnWorkerLoss(@TempDir Path output) throws Exception {
        runWorker(output, "");
    }

    /** Opt in only on a Linux worker with a dedicated delegated test subtree. */
    @Test
    @EnabledIfEnvironmentVariable(named = "SEATUNNEL_TEST_CGROUP_ROOT", matches = ".+")
    void isolatesMemoryFailure(@TempDir Path output) throws Exception {
        runWorker(output, System.getenv("SEATUNNEL_TEST_CGROUP_ROOT"));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "SEATUNNEL_TEST_CGROUP_ROOT", matches = ".+")
    void restoresAfterOomWithWorkerAdmission(@TempDir Path output) throws Exception {
        runWorker(output, System.getenv("SEATUNNEL_TEST_CGROUP_ROOT"), true);
    }

    private void runWorker(Path output, String cgroupRoot) throws Exception {
        runWorker(output, cgroupRoot, false);
    }

    private void runWorker(Path output, String cgroupRoot, boolean protect) throws Exception {
        Path trace = output.resolve("worker.log");
        ProcessBuilder builder =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-Xmx512m",
                                "-Dfile.encoding=UTF-8",
                                "-Dseatunnel.logs.path=" + output,
                                "-cp",
                                System.getProperty(
                                        "surefire.real.class.path",
                                        System.getProperty("java.class.path")),
                                JobSubprocessIsolationTest.class.getName(),
                                output.toString())
                        .redirectErrorStream(true)
                        .redirectOutput(trace.toFile());
        if (!cgroupRoot.isEmpty()) {
            builder.command().add(cgroupRoot);
            if (protect) {
                builder.command().add("protect");
            }
        }
        // Exercise native output before main() as well as normal Console output. Set this on
        // the isolated worker so that its children inherit it without changing Surefire.
        builder.environment()
                .merge("JAVA_TOOL_OPTIONS", "-Xlog:gc:stdout", (old, flag) -> old + " " + flag);
        Process worker = TestUtils.startWorker(builder);
        List<ProcessHandle> jobs = List.of();
        try {
            if (protect) {
                Path paused = output.resolve("after-oom");
                await().atMost(120, TimeUnit.SECONDS)
                        .failFast("Worker exited", () -> !worker.isAlive())
                        .until(() -> Files.exists(paused));
                // Freeze the worker, including the IPC reader, past the write lease.
                String pid = Long.toString(worker.pid());
                assertEquals(0, new ProcessBuilder("/bin/kill", "-STOP", pid).start().waitFor());
                try {
                    TimeUnit.SECONDS.sleep(8);
                } finally {
                    assertEquals(
                            0, new ProcessBuilder("/bin/kill", "-CONT", pid).start().waitFor());
                    Files.createFile(output.resolve("resumed"));
                }
            }
            Path proof = output.resolve("recovered");
            await().atMost(120, TimeUnit.SECONDS)
                    .failFast("Worker exited", () -> !worker.isAlive())
                    .until(() -> Files.exists(proof) && Files.size(proof) > 0);
            jobs = jobProcesses(worker.toHandle()).collect(Collectors.toList());
            assertEquals(1, jobs.size());
            log.info("Worker {} verified {}", worker.pid(), Files.readString(proof));
            Path orphan =
                    cgroupRoot.isEmpty() ? null : Worker.jobCgroup(cgroupRoot, 102, jobs.get(0));
            // Make sure a connector helper cannot keep writing after the worker disappears.
            Process helper = orphan == null ? null : startHelper(orphan);
            try {
                long start = System.nanoTime();
                worker.destroyForcibly();
                assertTrue(worker.waitFor(5, TimeUnit.SECONDS));
                jobs.get(0).onExit().get(5, TimeUnit.SECONDS);
                assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5));
                if (helper != null) {
                    assertTrue(
                            helper.waitFor(5, TimeUnit.SECONDS), "Live helper after worker loss");
                    assertEquals(137, helper.exitValue());
                    assertTrue(Files.readString(orphan.resolve("cgroup.procs")).isBlank());
                    // SIGKILL prevents the worker from removing the now empty directory.
                    Files.delete(orphan);
                }
            } finally {
                if (helper != null) {
                    helper.destroyForcibly();
                }
            }
        } catch (Throwable error) {
            logWorkerFailure(trace, error);
            throw error;
        } finally {
            jobs.forEach(ProcessHandle::destroyForcibly);
            jobProcesses(worker.toHandle()).forEach(ProcessHandle::destroyForcibly);
            worker.destroyForcibly();
            worker.waitFor(10, TimeUnit.SECONDS);
        }
    }

    // A Windows console host can be another direct child. It is not a job and must not be
    // counted or killed by test cleanup. Job PIDs are checked separately against the worker log.
    private static Stream<ProcessHandle> jobProcesses(ProcessHandle worker) {
        return worker.children()
                .filter(
                        child ->
                                child.info()
                                        .command()
                                        .map(command -> Path.of(command).getFileName().toString())
                                        .map(
                                                name ->
                                                        name.equalsIgnoreCase("java.exe")
                                                                || name.equals("java"))
                                        .orElse(true));
    }

    private static Process startHelper(Path group) throws Exception {
        Process helper =
                new ProcessBuilder(
                                "/bin/sh",
                                "-ec",
                                "echo $$ > \"$1/cgroup.procs\" || exit 125; exec sleep 90",
                                "helper",
                                group.toString())
                        .start();
        try {
            await().atMost(5, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    Files.readString(group.resolve("cgroup.procs"))
                                            .lines()
                                            .anyMatch(Long.toString(helper.pid())::equals));
            return helper;
        } catch (Throwable failure) {
            helper.destroyForcibly();
            throw failure;
        }
    }

    /** Native output can use the Windows console code page or end mid-character on a crash. */
    private static String readTrace(Path trace) throws IOException {
        return new String(Files.readAllBytes(trace), StandardCharsets.UTF_8);
    }

    private static void logWorkerFailure(Path trace, Throwable original) {
        try {
            List<String> lines = readTrace(trace).lines().collect(Collectors.toList());
            log.error(
                    "Worker trace: {}",
                    String.join(
                            System.lineSeparator(),
                            lines.subList(Math.max(0, lines.size() - 60), lines.size())));
        } catch (IOException | RuntimeException diagnostic) {
            original.addSuppressed(diagnostic);
        }
    }

    @Test
    void traceErrorsPreserveWorkerFailure(@TempDir Path output) throws Exception {
        Path trace = output.resolve("worker.log");
        Files.write(trace, new byte[] {'o', 'k', (byte) 0xc3});
        AssertionError original = new AssertionError("worker exited");
        assertEquals("ok\uFFFD", readTrace(trace));
        logWorkerFailure(trace, original);
        assertEquals(0, original.getSuppressed().length);
        Files.delete(trace);
        logWorkerFailure(trace, original);
        assertEquals(1, original.getSuppressed().length);
        assertTrue(original.getSuppressed()[0] instanceof IOException);
    }

    /** Start a single Hazelcast member and let its normal scheduler deploy both jobs. */
    public static void main(String[] args) throws Exception {
        Worker worker =
                new Worker(Path.of(args[0]), args.length > 1 ? args[1] : "", args.length > 2);
        worker.before();
        try {
            worker.verifyRecovery();
            System.in.read();
        } finally {
            worker.after();
        }
    }

    private static final class Worker extends AbstractSeaTunnelServerTest<Worker> {
        private final Path output;
        private final Path trace;

        private final String cgroupRoot;

        private final boolean protect;

        Worker(Path output, String cgroupRoot, boolean protect) {
            this.protect = protect;
            this.cgroupRoot = cgroupRoot;
            this.output = output;
            trace = output.resolve("worker.log");
        }

        @Override
        public SeaTunnelConfig loadSeaTunnelConfig() {
            SeaTunnelConfig config = super.loadSeaTunnelConfig();
            CheckpointStorageConfig storage = new CheckpointStorageConfig();
            storage.setStorage("localfile");
            HashMap<String, String> options = new HashMap<>();
            options.put("namespace", output.resolve("checkpoints").toString());
            storage.setStoragePluginConfig(options);
            CheckpointConfig checkpoint = new CheckpointConfig();
            checkpoint.setStorage(storage);
            config.getEngineConfig().setCheckpointConfig(checkpoint);
            // A synchronous split request and assignment must not require two Hazelcast threads.
            config.getHazelcastConfig()
                    .setProperty("hazelcast.operation.generic.thread.count", "1");
            config.getEngineConfig().setJobProcessLimit(2);
            if (!cgroupRoot.isEmpty()) {
                config.getEngineConfig().setJobProcessCgroupRoot(cgroupRoot);
                config.getEngineConfig().setJobProcessHeapMb(256);
                config.getEngineConfig().setJobProcessMemoryMb(640);
                config.getEngineConfig().setJobProcessCpuMillis(500);
            }
            if (protect) {
                // Budget two children despite spare count capacity. Exercise recovery after a
                // real OOM followed by a second loss within the original job retry budget.
                config.getEngineConfig().setJobProcessLimit(5);
                config.getEngineConfig().setJobProcessTotalCpuMillis(1000);
                config.getEngineConfig().setJobProcessTotalMemoryMb(1280);
                config.getEngineConfig().setJobProcessMaxConcurrentStarts(2);
                config.getEngineConfig().setWorkerLoadEnabled(true);
                config.getEngineConfig().setWorkerLoadMaxSystemMemoryUsage(.98);
            }
            config.getEngineConfig().setJobMetricsBackupInterval(1);
            return config;
        }

        /**
         * Reproduce a confirmation followed by loss of the Master before publication. Both grants
         * name a previous activation on the same member, but only one has a durable owner.
         */
        private void verifyUnconsumedGrants(JobRunIdentity run) {
            var slots = server.getSlotService();
            String previous =
                    SlotRequestId.namespace(nodeEngine.getLocalMember().getUuid())
                            + UUID.randomUUID();
            TaskGroupLocation location = new TaskGroupLocation(99L, 1, 1L);
            var owned =
                    instance.<PipelineLocation, Map<TaskGroupLocation, SlotProfile>>getMap(
                            Constant.IMAP_OWNED_SLOT_PROFILES);
            SlotProfile retained =
                    slots.requestSlot(99L, new ResourceProfile(), previous + ":0", run)
                            .getSlotProfile();
            assertNotNull(retained);
            try {
                assertTrue(slots.confirmSlot(retained));
                owned.set(
                        location.getPipelineLocation(), new HashMap<>(Map.of(location, retained)));
                SlotProfile lost =
                        slots.requestSlot(99L, new ResourceProfile(), previous + ":1", run)
                                .getSlotProfile();
                assertNotNull(lost);
                assertTrue(slots.confirmSlot(lost));
                await().atMost(25, TimeUnit.SECONDS)
                        .until(() -> !slots.isSlotAssigned(lost.getSequence()));
                assertTrue(slots.isSlotAssigned(retained.getSequence()));
            } finally {
                owned.delete(location.getPipelineLocation());
                slots.releaseSlot(99L, retained);
            }
        }

        /**
         * Use the actual stored reader queue as the oracle, even if the last emitted row is
         * replayed.
         */
        void verifyRecovery() throws Exception {
            // Lose the reply and repeat the same request before deployment. The worker must
            // return the exact allocation and release its unused startup budget on rollback.
            if (protect) {
                await().atMost(20, TimeUnit.SECONDS)
                        .untilAsserted(
                                () ->
                                        assertEquals(
                                                "2",
                                                server.getSlotService()
                                                        .getWorkerProfile()
                                                        .processSummary()
                                                        .get("available")));
            }
            ResourceProfile request = new ResourceProfile();
            var slots = server.getSlotService();
            JobRunIdentity run = new JobRunIdentity(1L, UUID.randomUUID());
            assertThrows(IllegalArgumentException.class, () -> slots.requestSlot(99L, request));
            SlotProfile first = slots.requestSlot(99L, request, "first", run, 256).getSlotProfile();
            assertNotNull(first);
            assertTrue(first.getLeaseHardLimitMillis() > 0);
            assertEquals(
                    first, slots.requestSlot(99L, request, "first", run, 256).getSlotProfile());
            assertNull(slots.requestSlot(99L, request, "first", run, 128).getSlotProfile());
            assertNull(slots.requestSlot(99L, request, "another", run, 128).getSlotProfile());
            assertEquals(0, jobProcesses(ProcessHandle.current()).count());
            slots.releaseSlot(99L, first);
            if (cgroupRoot.isEmpty()) {
                verifyUnconsumedGrants(run);
            }
            startJob(101L, "job_process_streaming.conf", false);
            startJob(102L, "job_process_parallel.conf", false);
            await().atMost(60, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    rows(101) >= 3
                                            && rows(102) >= 2
                                            && !checkpoints().isEmpty()
                                            && sourceCount(102) > 0);
            ProcessHandle a = job(101);
            ProcessHandle b = job(102);
            assertNotEquals(a, b);
            assertEquals(2, jobProcesses(ProcessHandle.current()).count());
            // The split enumerator and three parallel source groups share the same process.
            for (int group = 1; group <= 4; group++) {
                assertTrue(
                        server.getTaskExecutionService()
                                .isGroupActive(new TaskGroupLocation(102, 1, group)));
            }
            assertEquals(1, instance.getCluster().getMembers().size());
            assertNull(
                    slots.requestSlot(
                                    103L,
                                    request,
                                    "third",
                                    new JobRunIdentity(2L, UUID.randomUUID()))
                            .getSlotProfile());
            assertFalse(server.getSlotService().getWorkerProfile().accepts(103L));
            // Global pressure is checked before the process count. A busy startup may
            // temporarily mask the count rejection, but must never admit the third job.
            TaskGroupImmutableInformation third =
                    new TaskGroupImmutableInformation(
                            103L,
                            1L,
                            TaskGroupType.DEFAULT,
                            new TaskGroupLocation(103, 1, 1),
                            "over-capacity",
                            List.of(),
                            List.of(),
                            List.of());
            await().atMost(60, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                TaskDeployState rejected =
                                        server.getTaskExecutionService().deployTask(third);
                                assertFalse(
                                        rejected.isSuccess(),
                                        "Third job exceeded the worker budget");
                                String reason = rejected.getThrowableMsg();
                                if (reason.contains("job-process-limit")) {
                                    return true;
                                }
                                assertTrue(
                                        protect
                                                && reason.contains("Worker ")
                                                && reason.contains(" reached for "),
                                        reason);
                                log.info("Waiting for startup pressure to clear: {}", reason);
                                return false;
                            });
            long originalCount = sourceCount(102);
            if (cgroupRoot.isEmpty()) {
                assertTrue(a.destroyForcibly());
            } else {
                Path group = jobCgroup(cgroupRoot, 101, a);
                assertNotEquals(group, jobCgroup(cgroupRoot, 102, b));
                long beforeDump = rows(101);
                Process dump =
                        new ProcessBuilder("/bin/kill", "-QUIT", Long.toString(a.pid())).start();
                assertEquals(0, dump.waitFor());
                await().atMost(20, TimeUnit.SECONDS)
                        .until(
                                () ->
                                        readTrace(trace).contains("Full thread dump")
                                                && rows(101) > beforeDump);
                assertEquals(a, job(101));
                // Keep rmdir busy beyond the old one-second retry window after a real OOM.
                Path blocker = Files.createDirectory(group.resolve("busy"));
                try {
                    exhaustMemory(group);
                    a.onExit().get(10, TimeUnit.SECONDS);
                    // The JVM is gone, but the busy leaf still owns both groups.
                    assertTrue(
                            server.getTaskExecutionService()
                                    .isGroupActive(new TaskGroupLocation(101, 1, 1)));
                    TimeUnit.SECONDS.sleep(2);
                    assertTrue(
                            server.getTaskExecutionService()
                                    .isGroupActive(new TaskGroupLocation(101, 1, 1)));
                } finally {
                    Files.delete(blocker);
                }
                // Release the artificial rmdir blocker before pausing the worker. Its
                // independent cleanup deadline includes wall time spent in SIGSTOP.
                if (protect) {
                    Files.createFile(output.resolve("after-oom"));
                    await().atMost(25, TimeUnit.SECONDS)
                            .until(() -> Files.exists(output.resolve("resumed")));
                    assertTrue(b.isAlive(), "Healthy sibling exited during worker pause");
                }
                await().atMost(10, TimeUnit.SECONDS)
                        .until(
                                () ->
                                        !Files.exists(group)
                                                && readTrace(trace)
                                                        .lines()
                                                        .anyMatch(
                                                                line ->
                                                                        line.matches(
                                                                                "oom_kill [1-9][0-9]*")));
            }
            a.onExit().get(10, TimeUnit.SECONDS);
            int before = rows(102);
            CompletedCheckpoint checkpoint = checkpoints().get(0);
            String expected = nextSplit(checkpoint);
            assertNotEquals(firstSplit(readTrace(trace)), expected);
            await().atMost(40, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    rows(102) >= before + 3
                                            && restoredOutput()
                                            && sourceCount(102) > originalCount
                                            && sourceCount(101) > 0
                                            && checkpoints().stream()
                                                    .anyMatch(
                                                            c ->
                                                                    c.getCheckpointId()
                                                                            > checkpoint
                                                                                    .getCheckpointId()));
            ProcessHandle replacement = job(101);
            assertNotEquals(a.pid(), replacement.pid());
            assertEquals(b, job(102));
            assertTrue(b.isAlive());
            assertEquals(1, instance.getCluster().getMembers().size());
            String text = readTrace(trace);
            assertEquals(
                    expected,
                    firstSplit(text.substring(text.lastIndexOf("launched job 101 JVM "))));
            ProcessHandle last = cgroupRoot.isEmpty() ? replacement : killWithHelper(replacement);
            Path restoredGroup = cgroupRoot.isEmpty() ? null : jobCgroup(cgroupRoot, 101, last);
            server.getCoordinatorService().cancelJob(101L);
            if (restoredGroup != null) {
                await().atMost(10, TimeUnit.SECONDS).until(() -> !Files.exists(restoredGroup));
            }
            last.onExit().get(20, TimeUnit.SECONDS);
            assertFalse(
                    readTrace(trace)
                            .contains("Closing job 101 JVM " + last.pid() + " after channel loss"));
            await().atMost(15, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    server.getCoordinatorService().getJobStatus(101L)
                                            == JobStatus.CANCELED);
            Files.writeString(
                    output.resolve("recovered"),
                    "A "
                            + a.pid()
                            + " -> "
                            + replacement.pid()
                            + (last == replacement ? "" : " -> " + last.pid())
                            + ", checkpoint "
                            + checkpoint.getCheckpointId()
                            + ", first restored split "
                            + expected
                            + ", B "
                            + b.pid()
                            + " advanced from "
                            + before
                            + " to "
                            + rows(102)
                            + " rows, A canceled");
        }

        /** Leave a helper in the leaf when only the JVM dies. A retry must get a fresh leaf. */
        private ProcessHandle killWithHelper(ProcessHandle previous) throws Exception {
            Path group = jobCgroup(cgroupRoot, 101, previous);
            Process helper = startHelper(group);
            try {
                assertTrue(previous.destroyForcibly());
                previous.onExit().get(10, TimeUnit.SECONDS);
                await().atMost(30, TimeUnit.SECONDS)
                        .until(
                                () ->
                                        readTrace(trace)
                                                        .lines()
                                                        .filter(
                                                                line ->
                                                                        line.contains(
                                                                                "launched job 101 JVM "))
                                                        .count()
                                                == 3);
                assertFalse(Files.exists(group));
                assertTrue(helper.waitFor(5, TimeUnit.SECONDS));
                assertEquals(137, helper.exitValue());
                await().atMost(30, TimeUnit.SECONDS).until(this::restoredOutput);
                return job(101);
            } finally {
                helper.destroyForcibly();
            }
        }

        /**
         * Check the live process membership before applying pressure in the isolated test subtree.
         */
        private static Path jobCgroup(String cgroupRoot, long jobId, ProcessHandle handle)
                throws IOException {
            try (var entries =
                    Files.newDirectoryStream(Path.of(cgroupRoot), "seatunnel-" + jobId + "-*")) {
                for (Path group : entries) {
                    if (Files.readString(group.resolve("cgroup.procs"))
                            .trim()
                            .equals(Long.toString(handle.pid()))) {
                        assertEquals(
                                "50000 100000", Files.readString(group.resolve("cpu.max")).trim());
                        assertEquals(
                                "671088640", Files.readString(group.resolve("memory.max")).trim());
                        assertEquals(
                                "0", Files.readString(group.resolve("memory.swap.max")).trim());
                        assertEquals(
                                "1", Files.readString(group.resolve("memory.oom.group")).trim());
                        return group;
                    }
                }
            }
            throw new AssertionError("No job cgroup for PID " + handle.pid());
        }

        /** A bounded heap pre-touch in A's leaf must kill the entire group, including A. */
        private void exhaustMemory(Path group) throws Exception {
            Process pressure =
                    new ProcessBuilder(
                                    "/bin/sh",
                                    "-ec",
                                    "echo $$ > \"$1/cgroup.procs\" || exit 125; exec \"$2\" -Xms640m -Xmx640m -XX:+AlwaysPreTouch -version",
                                    "pressure",
                                    group.toString(),
                                    Path.of(System.getProperty("java.home"), "bin", "java")
                                            .toString())
                            .redirectError(ProcessBuilder.Redirect.INHERIT)
                            .start();
            try {
                assertTrue(pressure.waitFor(30, TimeUnit.SECONDS));
                assertEquals(137, pressure.exitValue());
            } finally {
                pressure.destroyForcibly();
            }
        }

        private long sourceCount(long jobId) {
            JobMetrics metrics = server.getCoordinatorService().getJobMetrics(jobId);
            return metrics.metrics().stream()
                    .filter(name -> name.startsWith(SOURCE_RECEIVED_COUNT))
                    .flatMap(name -> metrics.get(name).stream())
                    .mapToLong(value -> ((Number) value.value()).longValue())
                    .sum();
        }

        private List<CompletedCheckpoint> checkpoints() {
            return server.getCheckpointService().getLatestCheckpoint("101");
        }

        private String nextSplit(CompletedCheckpoint checkpoint) throws IOException {
            for (ActionState action : checkpoint.getTaskStates().values()) {
                for (ActionSubtaskState state : action.getSubtaskStates()) {
                    if (state != null && state.getState() != null && !state.getState().isEmpty()) {
                        List<byte[]> splits = state.getState();
                        Object next =
                                new DefaultSerializer<Serializable>().deserialize(splits.get(0));
                        if (next instanceof FakeSourceSplit) {
                            assertTrue(splits.size() < 120);
                            return ((FakeSourceSplit) next).splitId();
                        }
                    }
                }
            }
            throw new AssertionError(
                    "Missing source state in checkpoint " + checkpoint.getCheckpointId());
        }

        private String firstSplit(String text) {
            return text.lines()
                    .filter(line -> line.contains("jobId=101,") && line.contains("batch of split("))
                    .map(
                            line ->
                                    line.substring(
                                            line.indexOf("batch of split(")
                                                    + "batch of split(".length(),
                                            line.indexOf(") for table")))
                    .findFirst()
                    .orElseThrow();
        }

        private int rows(long id) throws IOException {
            return (int)
                    readTrace(trace)
                            .lines()
                            .filter(
                                    line ->
                                            line.startsWith("[" + id + "]")
                                                    && line.contains("ConsoleSinkWriter")
                                                    && line.contains("rowIndex="))
                            .count();
        }

        private boolean restoredOutput() throws IOException {
            String text = readTrace(trace);
            String prefix = "launched job 101 JVM ";
            int start = text.lastIndexOf(prefix);
            return start > text.indexOf(prefix)
                    && text.substring(start)
                            .lines()
                            .anyMatch(
                                    line -> line.startsWith("[101]") && line.contains("rowIndex="));
        }

        private ProcessHandle job(long id) throws IOException {
            String text = readTrace(trace);
            String prefix = "launched job " + id + " JVM ";
            long pid =
                    Long.parseLong(
                            text.substring(text.lastIndexOf(prefix) + prefix.length())
                                    .lines()
                                    .findFirst()
                                    .orElseThrow()
                                    .trim());
            return ProcessHandle.current()
                    .children()
                    .filter(child -> child.pid() == pid)
                    .findFirst()
                    .orElseThrow();
        }
    }
}
