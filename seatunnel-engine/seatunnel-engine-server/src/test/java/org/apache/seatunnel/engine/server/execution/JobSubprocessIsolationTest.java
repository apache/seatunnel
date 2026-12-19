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
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.checkpoint.ActionState;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.seatunnel.api.common.metrics.MetricNames.SOURCE_RECEIVED_COUNT;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Run the real Zeta server outside Surefire so the test can also simulate abrupt worker loss. */
@Slf4j
class JobSubprocessIsolationTest {
    @Test
    void isolatesJobsAndExitsOnWorkerLoss(@TempDir Path output) throws Exception {
        Path trace = output.resolve("worker.log");
        Process worker =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-Xmx512m",
                                "-Dseatunnel.logs.path=" + output,
                                "-cp",
                                System.getProperty(
                                        "surefire.real.class.path",
                                        System.getProperty("java.class.path")),
                                JobSubprocessIsolationTest.class.getName(),
                                output.toString())
                        .redirectErrorStream(true)
                        .redirectOutput(trace.toFile())
                        .start();
        List<ProcessHandle> jobs = List.of();
        try {
            Path proof = output.resolve("recovered");
            await().atMost(120, TimeUnit.SECONDS)
                    .failFast("Worker exited", () -> !worker.isAlive())
                    .until(() -> Files.exists(proof) && Files.size(proof) > 0);
            jobs = worker.children().collect(Collectors.toList());
            assertEquals(1, jobs.size());
            log.info("Worker {} verified {}", worker.pid(), Files.readString(proof));
            long start = System.nanoTime();
            worker.destroyForcibly();
            assertTrue(worker.waitFor(5, TimeUnit.SECONDS));
            jobs.get(0).onExit().get(5, TimeUnit.SECONDS);
            assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5));
        } catch (Throwable error) {
            List<String> lines = Files.readAllLines(trace);
            log.error(
                    "Worker trace: {}",
                    String.join(
                            System.lineSeparator(),
                            lines.subList(Math.max(0, lines.size() - 60), lines.size())));
            throw error;
        } finally {
            jobs.forEach(ProcessHandle::destroyForcibly);
            worker.children().forEach(ProcessHandle::destroyForcibly);
            worker.destroyForcibly();
            worker.waitFor(10, TimeUnit.SECONDS);
        }
    }

    /** Start a single Hazelcast member and let its normal scheduler deploy both jobs. */
    public static void main(String[] args) throws Exception {
        Worker worker = new Worker(Path.of(args[0]));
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

        Worker(Path output) {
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
            config.getEngineConfig().setJobProcessLimit(2);
            config.getEngineConfig().setJobMetricsBackupInterval(1);
            return config;
        }

        /**
         * Use the actual stored reader queue as the oracle, even if the last emitted row is
         * replayed.
         */
        void verifyRecovery() throws Exception {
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
            assertEquals(2, ProcessHandle.current().children().count());
            // The split enumerator and three parallel source groups share the same process.
            for (int group = 1; group <= 4; group++) {
                assertTrue(
                        server.getTaskExecutionService()
                                .isGroupActive(new TaskGroupLocation(102, 1, group)));
            }
            assertEquals(1, instance.getCluster().getMembers().size());
            TaskDeployState rejected =
                    server.getTaskExecutionService()
                            .deployTask(
                                    new TaskGroupImmutableInformation(
                                            103L,
                                            1L,
                                            TaskGroupType.DEFAULT,
                                            new TaskGroupLocation(103, 1, 1),
                                            "over-capacity",
                                            List.of(),
                                            List.of(),
                                            List.of()));
            assertFalse(rejected.isSuccess());
            assertTrue(rejected.getThrowableMsg().contains("job-process-limit"));
            long originalCount = sourceCount(102);
            assertTrue(a.destroyForcibly());
            a.onExit().get(10, TimeUnit.SECONDS);
            int before = rows(102);
            CompletedCheckpoint checkpoint = checkpoints().get(0);
            String expected = nextSplit(checkpoint);
            assertNotEquals(firstSplit(Files.readString(trace)), expected);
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
            String text = Files.readString(trace);
            assertEquals(
                    expected,
                    firstSplit(text.substring(text.lastIndexOf("launched job 101 JVM "))));
            server.getCoordinatorService().cancelJob(101L);
            replacement.onExit().get(20, TimeUnit.SECONDS);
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
                    Files.readString(trace)
                            .lines()
                            .filter(
                                    line ->
                                            line.startsWith("[" + id + "]")
                                                    && line.contains("ConsoleSinkWriter")
                                                    && line.contains("rowIndex="))
                            .count();
        }

        private boolean restoredOutput() throws IOException {
            String text = Files.readString(trace);
            String prefix = "launched job 101 JVM ";
            int start = text.lastIndexOf(prefix);
            return start > text.indexOf(prefix)
                    && text.substring(start)
                            .lines()
                            .anyMatch(
                                    line -> line.startsWith("[101]") && line.contains("rowIndex="));
        }

        private ProcessHandle job(long id) throws IOException {
            String text = Files.readString(trace);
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
