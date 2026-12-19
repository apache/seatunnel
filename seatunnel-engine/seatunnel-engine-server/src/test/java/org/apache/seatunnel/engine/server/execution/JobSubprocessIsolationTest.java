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

import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.internal.serialization.impl.HeapData;
import lombok.extern.slf4j.Slf4j;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test-only prototype of a worker routing Zeta task groups to one JVM per job. A separate
 * supervisor can kill that worker without killing Surefire. No child joins the Hazelcast cluster.
 */
@Slf4j
class JobSubprocessIsolationTest {

    @Test
    void isolatesJobsAndExitsOnWorkerLoss(@TempDir Path output) throws Exception {
        Process worker = launch("worker", output.toString());
        List<ProcessHandle> jobs = List.of();
        try {
            ProcessHandle a = awaitJob(worker, output, 1);
            ProcessHandle b = awaitJob(worker, output, 2);
            jobs = worker.children().collect(Collectors.toList());
            assertEquals(2, jobs.size());
            assertNotEquals(a, b);
            assertTrue(jobs.containsAll(List.of(a, b)));
            Path sibling = progress(output, 2, 1, b.pid());
            for (int group : List.of(1, 2, 3)) {
                Path file = progress(output, 1, group, a.pid());
                await().atMost(10, TimeUnit.SECONDS)
                        .until(() -> Files.exists(file) && Files.size(file) > 0);
            }
            long initial = Files.size(sibling);
            await().atMost(10, TimeUnit.SECONDS).until(() -> Files.size(sibling) > initial);
            log.info(
                    "Worker {} runs job 1 groups 1, 2, 3 in JVM {} and job 2 group 1 in JVM {}",
                    worker.pid(),
                    a.pid(),
                    b.pid());

            assertTrue(a.destroyForcibly());
            a.onExit().get(10, TimeUnit.SECONDS);
            long before = Files.size(sibling);
            await().atMost(10, TimeUnit.SECONDS).until(() -> Files.size(sibling) >= before + 3);
            assertTrue(worker.isAlive());
            assertTrue(b.isAlive());
            log.info(
                    "After JVM {} exited, job 2 in JVM {} advanced from {} to {} probe calls",
                    a.pid(),
                    b.pid(),
                    before,
                    Files.size(sibling));

            long start = System.nanoTime();
            worker.destroyForcibly();
            assertTrue(worker.waitFor(5, TimeUnit.SECONDS));
            b.onExit().get(5, TimeUnit.SECONDS);
            assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5));
            log.info(
                    "Job 2 exited after worker loss in {} ms",
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
        } finally {
            // Retain the handles because orphans disappear from worker.children().
            jobs.forEach(ProcessHandle::destroyForcibly);
            worker.children().forEach(ProcessHandle::destroyForcibly);
            worker.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
        }
    }

    /**
     * The worker owns the write end of each deployment pipe. EOF tells a job that its worker
     * disappeared, including when the worker could not run shutdown hooks.
     */
    public static void main(String[] args) throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        try {
            if ("worker".equals(args[0])) {
                runWorker(serializer, args[1]);
            } else {
                runJob(serializer, Long.parseLong(args[0]));
            }
        } finally {
            serializer.dispose();
        }
    }

    private static ProcessHandle awaitJob(Process worker, Path output, long jobId) {
        return await().atMost(30, TimeUnit.SECONDS)
                .failFast("Worker exited before deployment", () -> !worker.isAlive())
                .until(() -> findJob(worker, output, jobId), Optional::isPresent)
                .get();
    }

    private static Optional<ProcessHandle> findJob(Process worker, Path output, long jobId) {
        return worker.children()
                .filter(p -> Files.exists(progress(output, jobId, 1, p.pid())))
                .findFirst();
    }

    private static Process launch(String... args) throws IOException {
        // Prefer Surefire's manifest jar. Expanding hundreds of dependencies can exceed
        // the Windows command-line limit. Nested JVMs inherit the short class path.
        String classPath =
                System.getProperty(
                        "surefire.real.class.path", System.getProperty("java.class.path"));
        ProcessBuilder builder =
                new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Xmx128m",
                        "-cp",
                        classPath,
                        JobSubprocessIsolationTest.class.getName());
        builder.command().addAll(List.of(args));
        return builder.redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                .start();
    }

    /**
     * Interleave jobs so the worker must look up an existing child when the next group arrives.
     * Each frame carries the same nested Hazelcast Data objects used by PhysicalVertex.
     */
    private static void runWorker(InternalSerializationService serializer, String output)
            throws Exception {
        Map<Long, Process> jobs = new HashMap<>();
        try {
            long executionId = 0;
            for (TaskGroupLocation location :
                    List.of(
                            new TaskGroupLocation(1, 1, 1), new TaskGroupLocation(2, 1, 1),
                            new TaskGroupLocation(1, 1, 2), new TaskGroupLocation(1, 1, 3))) {
                long jobId = location.getJobId();
                Process child = jobs.get(jobId);
                if (child == null) {
                    child = launch(Long.toString(jobId));
                    jobs.put(jobId, child);
                }
                Data task = serializer.toData(new ProbeTask(output, location));
                TaskGroupImmutableInformation group =
                        new TaskGroupImmutableInformation(
                                jobId,
                                ++executionId,
                                TaskGroupType.DEFAULT,
                                location,
                                "probe",
                                List.of(task),
                                List.of(Set.of()),
                                List.of(Set.of()));
                Data payload = serializer.toData(group);
                byte[] frame = payload.toByteArray();
                DataOutputStream pipe = new DataOutputStream(child.getOutputStream());
                pipe.writeInt(frame.length);
                pipe.write(frame);
                pipe.flush();
            }
            // EOF also bounds the lifetime of the worker if the test supervisor disappears.
            System.in.read();
        } finally {
            jobs.values().forEach(Process::destroyForcibly);
        }
    }

    /**
     * Only the controlled, single-task test payload is supported. Keep pipe reads independent of
     * task progress so even an active job observes worker death.
     */
    private static void runJob(InternalSerializationService serializer, long jobId)
            throws Exception {
        DataInputStream pipe = new DataInputStream(System.in);
        while (true) {
            int length;
            try {
                length = pipe.readInt();
            } catch (EOFException workerGone) {
                return;
            }
            // This test only sends small, single-task deployments.
            if (length <= 0 || length > 1024 * 1024) {
                throw new IOException("Unexpected deployment size " + length);
            }
            byte[] frame = new byte[length];
            pipe.readFully(frame);
            TaskGroupImmutableInformation info = serializer.toObject(new HeapData(frame));
            if (info.getJobId() != jobId || info.getTaskGroupLocation().getJobId() != jobId) {
                throw new IllegalArgumentException("Wrong job for " + info.getTaskGroupLocation());
            }
            if (info.getTasksData().size() != 1) {
                throw new IllegalArgumentException("Expected a single probe per group");
            }
            Task task = serializer.toObject(info.getTasksData().get(0));
            TaskGroup group =
                    TaskGroupUtils.createTaskGroup(
                            info.getTaskGroupType(),
                            info.getTaskGroupLocation(),
                            info.getTaskGroupName(),
                            List.of(task));
            group.init();
            for (Task member : group.getTasks()) {
                Thread thread = new Thread(() -> runTask(member), info.getTaskGroupName());
                // Only the pipe reader owns the JVM lifetime. The probe holds no open resources.
                thread.setDaemon(true);
                thread.start();
            }
        }
    }

    private static void runTask(Task task) {
        try {
            try {
                task.init();
                while (!task.call().isDone()) {
                    Thread.sleep(50);
                }
            } finally {
                task.close();
            }
        } catch (Exception e) {
            throw new IllegalStateException("Probe failed for task " + task.getTaskID(), e);
        }
    }

    private static Path progress(Path output, long jobId, long groupId, long pid) {
        return output.resolve(jobId + "-" + groupId + "-" + pid);
    }

    /**
     * One byte per completed call lets the supervisor observe progress from the same task and
     * process before and after the sibling crash.
     */
    private static final class ProbeTask implements Task {
        private static final long serialVersionUID = 1L;
        private final String output;
        private final TaskGroupLocation location;

        private ProbeTask(String output, TaskGroupLocation location) {
            this.output = output;
            this.location = location;
        }

        @Override
        public ProgressState call() throws IOException {
            Path file =
                    progress(
                            Path.of(output),
                            location.getJobId(),
                            location.getTaskGroupId(),
                            ProcessHandle.current().pid());
            Files.write(file, new byte[] {1}, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            return ProgressState.MADE_PROGRESS;
        }

        @Override
        public Long getTaskID() {
            return location.getTaskGroupId();
        }
    }
}
