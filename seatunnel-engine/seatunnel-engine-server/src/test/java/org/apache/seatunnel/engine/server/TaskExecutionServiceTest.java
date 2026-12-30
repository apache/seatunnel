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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.shade.com.google.common.collect.Lists;

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.common.exception.JobRestoreInProgressException;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.classloader.DefaultClassLoaderService;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskRestoreOperation;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.BlockTask;
import org.apache.seatunnel.engine.server.execution.ExceptionTestTask;
import org.apache.seatunnel.engine.server.execution.FixedCallTestTimeTask;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.StopTimeTestTask;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskCallTimer;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroup;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.TaskRuntimeGateway.TerminalMetricsTooLarge;
import org.apache.seatunnel.engine.server.execution.TaskServices;
import org.apache.seatunnel.engine.server.execution.TaskTracker;
import org.apache.seatunnel.engine.server.execution.TestTask;
import org.apache.seatunnel.engine.server.master.cleanup.PipelineCleanupRecord;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.process.JobProcessBackend;
import org.apache.seatunnel.engine.server.process.child.JobProcessRunner;
import org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel;
import org.apache.seatunnel.engine.server.process.ipc.ReplyChannel;
import org.apache.seatunnel.engine.server.process.launcher.JobProcessLauncher;
import org.apache.seatunnel.engine.server.process.resource.JobProcessCgroup;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.service.jar.ServerConnectorPackageClient;
import org.apache.seatunnel.engine.server.task.SeaTunnelTask;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.CancelTaskOperation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceRegisterOperation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.HazelcastOverloadException;
import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.exception.RetryableHazelcastException;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.NonNull;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Collections.emptySet;
import static org.apache.seatunnel.engine.server.execution.ExecutionState.CANCELED;
import static org.apache.seatunnel.engine.server.execution.ExecutionState.FAILED;
import static org.apache.seatunnel.engine.server.execution.ExecutionState.FINISHED;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TaskExecutionServiceTest extends AbstractSeaTunnelServerTest {

    static FlakeIdGenerator FLAKE_ID_GENERATOR;
    long taskRunTime = 2000;
    long jobId = 10001;
    int pipeLineId = 100001;

    @Test
    void rejectsIncompleteLimitsAndOrdinaryDirectories(@TempDir Path directory) {
        EngineConfig config = new EngineConfig();
        Assertions.assertNull(JobProcessCgroup.from(config));
        config.setJobProcessCpuMillis(500);
        assertThrows(IllegalArgumentException.class, () -> JobProcessCgroup.from(config));
        config.setJobProcessCgroupRoot(directory.toString());
        config.setJobProcessMemoryMb(768);
        assertThrows(IllegalArgumentException.class, () -> JobProcessCgroup.from(config));
        config.setJobProcessLimit(2);
        config.setJobProcessCpuMillis(9);
        assertThrows(IllegalArgumentException.class, () -> JobProcessCgroup.from(config));
        config.setJobProcessCpuMillis(500);
        config.setJobProcessMemoryMb(config.getJobProcessHeapMb());
        assertThrows(IllegalArgumentException.class, () -> JobProcessCgroup.from(config));
        config.setJobProcessMemoryMb(768);
        assertTrue(
                assertThrows(IllegalArgumentException.class, () -> JobProcessCgroup.from(config))
                        .getMessage()
                        .contains(directory.toString()));
    }

    /** Force a child round trip before it can acknowledge deployment. */
    private static final class HeldDeploymentTask extends TestTask {
        private final String hook;

        private final long ownerJobId;

        HeldDeploymentTask(Path hook, long ownerJobId) {
            super(new AtomicBoolean(false), 50, false);
            this.hook = hook.toString();
            this.ownerJobId = ownerJobId;
        }

        @Override
        public void setTaskExecutionContext(TaskExecutionContext context) {
            Runtime.getRuntime()
                    .addShutdownHook(
                            new Thread(
                                    () -> {
                                        try {
                                            // Make an accidental halt on pipe EOF observable, even
                                            // on a fast host.
                                            TimeUnit.MILLISECONDS.sleep(300);
                                            Files.writeString(Path.of(hook), "done");
                                        } catch (InterruptedException | IOException e) {
                                            throw new AssertionError(e);
                                        }
                                    }));
            context.errorCounters()
                    .addAndGet(
                            "v1:" + ownerJobId + ":1:1:deploy:total",
                            ProcessHandle.current().pid());
        }
    }

    @ParameterizedTest
    @CsvSource({"false,true", "true,true", "true,false"})
    void jobProcessOwnsGroupUntilExitCallback(
            boolean loseChildDuringDeploy, boolean cancel, @TempDir Path temp) throws Exception {
        Path hook = temp.resolve("shutdown");
        TaskExecutionService owner = Mockito.mock(TaskExecutionService.class);
        Mockito.when(owner.getNodeEngine())
                .thenReturn(server.getTaskExecutionService().getNodeEngine());
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        config.setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
        String root = System.getenv("SEATUNNEL_TEST_CGROUP_ROOT");
        if (loseChildDuringDeploy && root != null && !root.isEmpty()) {
            config.setJobProcessCgroupRoot(root);
            config.setJobProcessHeapMb(256);
            config.setJobProcessCpuMillis(500);
            config.setJobProcessMemoryMb(640);
        }
        JobProcessCgroup limits = JobProcessCgroup.from(config);
        TaskGroupLocation group = new TaskGroupLocation(jobId, 1, 1);
        TaskGroupImmutableInformation info =
                new TaskGroupImmutableInformation(
                        jobId,
                        17L,
                        TaskGroupType.DEFAULT,
                        group,
                        "held-deployment",
                        List.of(
                                nodeEngine
                                        .getSerializationService()
                                        .toData(new HeldDeploymentTask(hook, jobId))),
                        List.of(emptySet()),
                        List.of(emptySet()));
        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        CompletableFuture<Long> pid = new CompletableFuture<>();
        CountDownLatch resume = new CountDownLatch(1);
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(
                                        Mockito.eq("v1:" + jobId + ":1:1:deploy:total"),
                                        Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            pid.complete(call.getArgument(1));
                            assertTrue(resume.await(20, TimeUnit.SECONDS));
                            return 0L;
                        });
        // Run the terminal report and the exit callback separately. This lets the test hold
        // the registry in the interval after OS exit but before cleanup is confirmed.
        BlockingQueue<Runnable> callbacks = new LinkedBlockingQueue<>();
        try (JobProcessBackend manager =
                new JobProcessBackend(owner, config, stores, callbacks::add, limits)) {
            Future<TaskDeployState> deploy =
                    CompletableFuture.supplyAsync(() -> manager.deploy(info));
            ProcessHandle child = ProcessHandle.of(pid.get(20, TimeUnit.SECONDS)).orElseThrow();
            assertTrue(manager.isGroupActive(group));
            Assertions.assertFalse(deploy.isDone());
            if (cancel) {
                manager.cancel(group);
            }
            if (loseChildDuringDeploy) {
                if (limits == null) {
                    assertTrue(child.destroyForcibly());
                } else {
                    // The synchronous deploy failure also drives recovery. Hold the leaf after
                    // JVM exit to check that neither notification path starts recovery early.
                    try (var groups =
                            Files.newDirectoryStream(Path.of(root), "seatunnel-" + jobId + "-*")) {
                        Path leaf = groups.iterator().next();
                        assertEquals(
                                Long.toString(child.pid()),
                                Files.readString(leaf.resolve("cgroup.procs")).trim());
                        Path blocker = Files.createDirectory(leaf.resolve("busy"));
                        try {
                            assertTrue(child.destroyForcibly());
                            child.onExit().get(10, TimeUnit.SECONDS);
                            assertThrows(
                                    TimeoutException.class,
                                    () -> deploy.get(500, TimeUnit.MILLISECONDS));
                            assertTrue(manager.isGroupActive(group));
                        } finally {
                            Files.delete(blocker);
                        }
                    }
                }
                Assertions.assertFalse(deploy.get(10, TimeUnit.SECONDS).isSuccess());
            } else {
                resume.countDown();
                assertTrue(deploy.get(10, TimeUnit.SECONDS).isSuccess());
                runNextCallback(callbacks);
            }
            child.onExit().get(10, TimeUnit.SECONDS);
            assertEquals(
                    !loseChildDuringDeploy, Files.exists(hook), "Child shutdown hook completion");
            assertTrue(manager.isGroupActive(group));
            Assertions.assertFalse(manager.deploy(info).isSuccess());
            if (cancel) {
                manager.cancel(group);
            }
            Mockito.verify(owner, Mockito.never())
                    .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());

            runNextCallback(callbacks);
            Assertions.assertFalse(manager.isGroupActive(group));
            if (!cancel) {
                // Synchronous deploy failure is the single terminal reporting path for this
                // deployment; exited() must not queue a duplicate async FAILED report.
                Assertions.assertNull(callbacks.poll(200, TimeUnit.MILLISECONDS));
                Mockito.verify(owner, Mockito.never())
                        .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());
            } else {
                // Even on a failed deploy the canceling Master needs its own reply.
                // Exit releases the fence. The Worker still owns the receipt until the separate
                // status callback gets a reply, without holding up the exit thread.
                assertEquals(Long.valueOf(17L), manager.pendingTerminalExecution(group));
                Mockito.verify(owner, Mockito.never())
                        .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());
                runNextCallback(callbacks);
                Assertions.assertNull(manager.pendingTerminalExecution(group));
                Mockito.verify(owner)
                        .notifyTaskStatusToMaster(
                                Mockito.eq(group),
                                Mockito.argThat(
                                        state ->
                                                state.getExecutionState() == CANCELED
                                                        && Long.valueOf(17L)
                                                                .equals(state.getExecutionId())));
            }
        } finally {
            resume.countDown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void jobProcessOwnsGroupWhileResolvingLocalJars(boolean lookupFails) throws Exception {
        TaskExecutionService owner = Mockito.spy(server.getTaskExecutionService());
        ServerConnectorPackageClient jars = Mockito.mock(ServerConnectorPackageClient.class);
        ReflectionUtils.setField(
                owner, TaskExecutionService.class, "serverConnectorPackageClient", jars);
        Mockito.doNothing().when(owner).notifyTaskStatusToMaster(Mockito.any(), Mockito.any());
        CountDownLatch resolving = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Mockito.when(jars.getConnectorJarFromLocal(Mockito.anySet()))
                .thenAnswer(
                        call -> {
                            resolving.countDown();
                            assertTrue(resume.await(20, TimeUnit.SECONDS));
                            if (lookupFails) {
                                throw new IllegalStateException("Connector lookup failed");
                            }
                            return emptySet();
                        });
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        TaskGroupLocation group = new TaskGroupLocation(jobId, 1, 1);
        TaskGroupImmutableInformation info =
                new TaskGroupImmutableInformation(
                        jobId,
                        18L,
                        TaskGroupType.DEFAULT,
                        group,
                        "resolving",
                        List.of(
                                nodeEngine
                                        .getSerializationService()
                                        .toData(new TestTask(new AtomicBoolean(false), 50, false))),
                        List.of(emptySet()),
                        List.of(Set.of(new ConnectorJarIdentifier())));
        try (JobProcessBackend manager =
                new JobProcessBackend(
                        owner,
                        config,
                        Mockito.mock(EngineStateStores.class),
                        CompletableFuture.EXECUTOR,
                        null)) {
            ReflectionUtils.setField(
                    owner,
                    TaskExecutionService.class,
                    "execution",
                    WorkerExecution.isolated(manager));
            Future<TaskDeployState> deploy =
                    CompletableFuture.supplyAsync(() -> owner.deployTask(info));
            try {
                assertTrue(resolving.await(10, TimeUnit.SECONDS));
                assertTrue(
                        owner.isGroupActive(group),
                        "Invisible while resolving local connector jars");
                owner.cancelTaskGroup(group);
            } finally {
                resume.countDown();
            }
            assertEquals(!lookupFails, deploy.get(10, TimeUnit.SECONDS).isSuccess());
            await().atMost(10, TimeUnit.SECONDS).until(() -> !owner.isGroupActive(group));
            Mockito.verify(owner, Mockito.timeout(5000))
                    .notifyTaskStatusToMaster(
                            Mockito.eq(group),
                            Mockito.argThat(state -> state.getExecutionState() == CANCELED));
        }
    }

    private static void runNextCallback(BlockingQueue<Runnable> callbacks)
            throws InterruptedException {
        Runnable next = callbacks.poll(10, TimeUnit.SECONDS);
        Assertions.assertNotNull(next, "Timed out waiting for a job process callback");
        next.run();
    }

    public static final class ClassPathProbe {
        public static void main(String[] args) throws IOException {
            Files.writeString(Path.of(args[0]), System.getProperty("java.class.path"));
            try (OutputStream reply = ReplyChannel.connect(System.in)) {
                System.in.read();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void windowsJobLauncherHandlesLongClassPaths(boolean failToStart, @TempDir Path temp)
            throws Exception {
        Path observed = temp.resolve("classpath.txt");
        String path =
                System.getProperty(
                                "surefire.real.class.path", System.getProperty("java.class.path"))
                        + (File.pathSeparator + "C:\\test folder\\lib #1\\driver.jar").repeat(1200);
        String java =
                failToStart
                        ? temp.resolve("missing-java").toString()
                        : Path.of(System.getProperty("java.home"), "bin", "java").toString();
        ProcessBuilder builder =
                new ProcessBuilder(
                                java,
                                "-cp",
                                path,
                                ClassPathProbe.class.getName(),
                                observed.toString())
                        .redirectError(ProcessBuilder.Redirect.INHERIT);
        if (failToStart) {
            assertThrows(IOException.class, () -> JobProcessLauncher.startWindows(builder));
        } else {
            Process probe = JobProcessLauncher.startWindows(builder);
            try {
                try (InputStream reply = JobProcessLauncher.listenForWindowsReply(probe).get()) {
                    assertTrue(probe.isAlive());
                    Assertions.assertFalse(
                            Files.exists(Path.of(builder.command().get(2).substring(1))));
                    probe.getOutputStream().close();
                    assertTrue(probe.waitFor(10, TimeUnit.SECONDS));
                }
                assertEquals(0, probe.exitValue());
                assertEquals(path, Files.readString(observed));
            } finally {
                probe.destroyForcibly();
            }
        }
        assertTrue(builder.command().get(2).startsWith("@"));
        Path argsFile = Path.of(builder.command().get(2).substring(1));
        await().atMost(5, TimeUnit.SECONDS).until(() -> !Files.exists(argsFile));
    }

    /** Exercise the Windows reply path even on builders that use the inherited descriptor. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void jobProcessValidatesReplyPeerBeforeReadingFrames(boolean wrongToken) throws Exception {
        Process process = Mockito.mock(Process.class);
        CompletableFuture<Process> exit = new CompletableFuture<>();
        ByteArrayOutputStream settings = new ByteArrayOutputStream();
        Mockito.when(process.getOutputStream()).thenReturn(settings);
        Mockito.when(process.onExit()).thenReturn(exit);
        Mockito.when(process.isAlive()).thenReturn(true);
        try {
            var replies = ReplyChannel.listen(process);
            byte[] bootstrap = settings.toByteArray();
            var accepted =
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    return replies.get();
                                } catch (IOException e) {
                                    throw new java.io.UncheckedIOException(e);
                                }
                            });
            if (wrongToken) {
                byte[] bad = bootstrap.clone();
                bad[bad.length - 1] ^= 1;
                try (OutputStream rogue = ReplyChannel.connect(new ByteArrayInputStream(bad))) {
                    rogue.write(99);
                    rogue.flush();
                }
                Thread.sleep(50);
                Assertions.assertFalse(accepted.isDone());
            }
            try (OutputStream child = ReplyChannel.connect(new ByteArrayInputStream(bootstrap))) {
                child.write(42);
                child.flush();
                try (InputStream worker = accepted.get(5, TimeUnit.SECONDS)) {
                    assertEquals(42, worker.read());
                }
            }
        } finally {
            exit.complete(process);
        }
    }

    @Test
    void jobProcessReplyHandshakeStopsIfProcessExitsOnInvalidPeer() throws Exception {
        Process process = Mockito.mock(Process.class);
        CompletableFuture<Process> exit = new CompletableFuture<>();
        ByteArrayOutputStream settings = new ByteArrayOutputStream();
        Mockito.when(process.getOutputStream()).thenReturn(settings);
        Mockito.when(process.onExit()).thenReturn(exit);
        Mockito.when(process.isAlive()).thenReturn(false);
        try {
            var replies = ReplyChannel.listen(process);
            byte[] bad = settings.toByteArray();
            bad[bad.length - 1] ^= 1;
            try (OutputStream rogue = ReplyChannel.connect(new ByteArrayInputStream(bad))) {
                assertThrows(IOException.class, replies::get);
            }
        } finally {
            exit.complete(process);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void childHandsOffTheCompletingGroupWithoutWaitingForPeriodicReceipt(boolean rejectSnapshot)
            throws Exception {
        JobProcessRunner runner = Mockito.mock(JobProcessRunner.class);
        TaskExecutionContext context = Mockito.mock(TaskExecutionContext.class);
        Mockito.when(
                        runner.createExecutionContext(
                                Mockito.any(), Mockito.any(), Mockito.any(), Mockito.anyLong()))
                .thenReturn(context);
        TaskGroupLocation group = newTaskGroupLocation();
        TaskLocation location = new TaskLocation(group, 1L, 0);
        SeaTunnelTask task = Mockito.mock(SeaTunnelTask.class);
        SeaTunnelMetricsContext metrics = new SeaTunnelMetricsContext();
        metrics.counter("rows").set(90);
        Mockito.when(task.getTaskID()).thenReturn(location.getTaskID());
        Mockito.when(task.getTaskLocation()).thenReturn(location);
        Mockito.when(task.getMetricsContext()).thenReturn(metrics);

        CountDownLatch periodicSent = new CountDownLatch(1);
        CountDownLatch acknowledge = new CountDownLatch(1);
        List<Long> delivered = new CopyOnWriteArrayList<>();
        CompletableFuture<TaskExecutionState> handoff = new CompletableFuture<>();
        Mockito.doAnswer(
                        invocation -> {
                            assertTrue(rejectSnapshot);
                            handoff.complete(invocation.getArgument(0));
                            return null;
                        })
                .when(runner)
                .reportTaskStatus(Mockito.any());
        Mockito.doAnswer(
                        invocation -> {
                            Map<TaskLocation, SeaTunnelMetricsContext> snapshot =
                                    invocation.getArgument(0);
                            if (!snapshot.containsKey(location)) {
                                return null; // A tick before task deployment.
                            }
                            long rows = snapshot.get(location).counter("rows").getCount();
                            if (rows == 90) {
                                periodicSent.countDown();
                                assertTrue(acknowledge.await(15, TimeUnit.SECONDS));
                            }
                            delivered.add(rows);
                            TaskExecutionState terminal = invocation.getArgument(3);
                            if (terminal != null) {
                                assertEquals(
                                        Map.of(group, terminal.getExecutionId()),
                                        invocation.getArgument(2));
                                assertEquals(1, snapshot.size());
                                if (rejectSnapshot) {
                                    throw new TerminalMetricsTooLarge(1024);
                                }
                                handoff.complete(terminal);
                            }
                            return null;
                        })
                .when(runner)
                .reportMetricsSnapshot(
                        Mockito.anyMap(), Mockito.anyMap(), Mockito.anyMap(), Mockito.any());
        Mockito.when(task.call())
                .thenAnswer(
                        invocation -> {
                            assertTrue(periodicSent.await(10, TimeUnit.SECONDS));
                            metrics.counter("rows").set(100);
                            return ProgressState.DONE;
                        });

        SeaTunnelConfig config = new SeaTunnelConfig();
        config.getEngineConfig().setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
        config.getEngineConfig().setJobMetricsBackupInterval(5);
        TaskExecutionService child =
                new TaskExecutionService(
                        runner,
                        config,
                        (InternalSerializationService) nodeEngine.getSerializationService());
        try {
            Future<TaskExecutionState> done =
                    deployLocalTask(
                            child, new TaskGroupDefaultImpl(group, "metrics", List.of(task)));
            TaskExecutionState result = done.get(12, TimeUnit.SECONDS);
            assertEquals(FINISHED, result.getExecutionState());
            // Even the status-only fallback must arrive while the periodic receipt is blocked.
            assertEquals(
                    result.getExecutionId(), handoff.get(5, TimeUnit.SECONDS).getExecutionId());
            assertEquals(List.of(100L), delivered);
            acknowledge.countDown();
            await().atMost(5, TimeUnit.SECONDS).until(() -> delivered.equals(List.of(100L, 90L)));
            Mockito.verify(runner, Mockito.never()).closeChannel();
        } finally {
            acknowledge.countDown();
            child.shutdown();
        }
    }

    /** A burst of blocked requests must not close IPC or starve cancellation and responses. */
    @Test
    void jobProcessChannelRejectsExcessWorkWithoutDisconnecting() throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) nodeEngine.getSerializationService();
        CountDownLatch entered = new CountDownLatch(32);
        CountDownLatch release = new CountDownLatch(1);
        try (PipedInputStream requests = new PipedInputStream();
                PipedInputStream replies = new PipedInputStream();
                PipedOutputStream upload = new PipedOutputStream(requests);
                PipedOutputStream download = new PipedOutputStream(replies);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, replies, upload, error -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, requests, download, error -> {})) {
            worker.start((command, input) -> null);
            child.start(
                    (command, input) -> {
                        if ("invoke".equals(command)) {
                            entered.countDown();
                            release.await(20, TimeUnit.SECONDS);
                        }
                        return command;
                    });
            List<Future<String>> waiting = new ArrayList<>();
            for (int i = 0; i < 32; i++) {
                waiting.add(worker.request("invoke"));
            }
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            ExecutionException busy =
                    assertThrows(
                            ExecutionException.class,
                            () -> worker.request("invoke").get(5, TimeUnit.SECONDS));
            assertTrue(busy.getCause().getMessage().contains("busy"));
            assertEquals("cancel", worker.request("cancel").get(5, TimeUnit.SECONDS));
            release.countDown();
            for (Future<String> result : waiting) {
                assertEquals("invoke", result.get(5, TimeUnit.SECONDS));
            }
        } finally {
            release.countDown();
        }
    }

    @BeforeAll
    public void before() {
        super.before();
        FLAKE_ID_GENERATOR = instance.getFlakeIdGenerator("test");
    }

    private PassiveCompletableFuture<TaskExecutionState> deployLocalTask(
            TaskExecutionService taskExecutionService, @NonNull TaskGroup taskGroup) {
        Long taskId = taskGroup.getTasks().iterator().next().getTaskID();
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        classLoaders.put(taskId, Thread.currentThread().getContextClassLoader());
        return taskExecutionService.deployLocalTask(
                FLAKE_ID_GENERATOR.newId(),
                taskGroup,
                classLoaders,
                new ConcurrentHashMap<>(),
                () -> {},
                failure -> {});
    }

    /**
     * A task can fail or be cancelled while another blocking worker has not yet been scheduled.
     * Cleanup must let that worker release the startup latch so deployment and the final result
     * both return.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testBlockingDeploymentCompletesAfterEarlyFailureOrCancellation(
            boolean cancelDuringStartup) throws Exception {
        TaskExecutionService service = server.getTaskExecutionService();
        ExecutorService originalExecutor = getField(service, "executorService");
        CountDownLatch failFirstTask = new CountDownLatch(1);
        CountDownLatch firstTaskClosed = new CountDownLatch(1);
        CountDownLatch startSecondWorker = new CountDownLatch(1);
        CountDownLatch workersSubmitted = new CountDownLatch(2);
        AtomicInteger workerNumber = new AtomicInteger();
        AtomicReference<Thread> deploymentThread = new AtomicReference<>();
        ExecutorService workers =
                new ThreadPoolExecutor(
                        0,
                        Integer.MAX_VALUE,
                        60L,
                        TimeUnit.SECONDS,
                        new SynchronousQueue<>(),
                        runnable -> {
                            int number = workerNumber.incrementAndGet();
                            Thread thread =
                                    new Thread(
                                            () -> {
                                                try {
                                                    if (number == 2) {
                                                        startSecondWorker.await();
                                                    }
                                                    runnable.run();
                                                } catch (InterruptedException e) {
                                                    Thread.currentThread().interrupt();
                                                }
                                            },
                                            "delayed-blocking-worker-" + number);
                            thread.setDaemon(true);
                            return thread;
                        }) {
                    @Override
                    public void execute(Runnable command) {
                        super.execute(command);
                        workersSubmitted.countDown();
                    }
                };
        ExecutorService deployer = Executors.newSingleThreadExecutor();
        TaskGroupLocation location = newTaskGroupLocation();
        String failureMessage = "Source permission denied during initialization";
        Task failingTask =
                new TestTask(new AtomicBoolean(true), 0, false) {
                    @Override
                    public void init() throws Exception {
                        failFirstTask.await();
                        throw new IllegalStateException(failureMessage);
                    }

                    @Override
                    public void close() {
                        firstTaskClosed.countDown();
                    }
                };
        Task delayedTask = new TestTask(new AtomicBoolean(true), 0, false);
        TaskGroup group =
                new TaskGroupDefaultImpl(
                        location,
                        "early-startup-failure",
                        Lists.newArrayList(failingTask, delayedTask));
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        for (Task task : group.getTasks()) {
            classLoaders.put(task.getTaskID(), Thread.currentThread().getContextClassLoader());
        }

        ReflectionUtils.setField(service, "executorService", workers);
        Future<PassiveCompletableFuture<TaskExecutionState>> deployment = null;
        try {
            Future<PassiveCompletableFuture<TaskExecutionState>> submittedDeployment =
                    deployer.submit(
                            () -> {
                                deploymentThread.set(Thread.currentThread());
                                return service.deployLocalTask(
                                        FLAKE_ID_GENERATOR.newId(),
                                        group,
                                        classLoaders,
                                        new ConcurrentHashMap<>(),
                                        () -> {},
                                        failure -> {});
                            });
            deployment = submittedDeployment;
            assertTrue(workersSubmitted.await(10, TimeUnit.SECONDS));
            // Both executor submissions have returned, so an unfinished deployment can only
            // be waiting for the delayed worker's startup signal, not submitting a worker.
            await().atMost(10, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                Thread thread = deploymentThread.get();
                                return !submittedDeployment.isDone()
                                        && thread.getState() == Thread.State.WAITING;
                            });
            if (cancelDuringStartup) {
                service.cancelTaskGroup(location);
            } else {
                failFirstTask.countDown();
                assertTrue(firstTaskClosed.await(10, TimeUnit.SECONDS));
            }
            startSecondWorker.countDown();

            TaskExecutionState result =
                    deployment.get(10, TimeUnit.SECONDS).get(10, TimeUnit.SECONDS);
            assertEquals(cancelDuringStartup ? CANCELED : FAILED, result.getExecutionState());
            if (!cancelDuringStartup) {
                assertTrue(result.getThrowableMsg().contains(failureMessage));
            }
        } finally {
            failFirstTask.countDown();
            startSecondWorker.countDown();
            if (deployment != null) {
                deployment.cancel(true);
            }
            service.cancelTaskGroup(location);
            workers.shutdownNow();
            deployer.shutdownNow();
            workers.awaitTermination(10, TimeUnit.SECONDS);
            deployer.awaitTermination(10, TimeUnit.SECONDS);
            ReflectionUtils.setField(service, "executorService", originalExecutor);
        }
    }

    private TaskExecutionService newChildService(ThreadShareMode mode) {
        JobProcessRunner runner = Mockito.mock(JobProcessRunner.class);
        Mockito.when(
                        runner.createExecutionContext(
                                Mockito.any(), Mockito.any(), Mockito.any(), Mockito.anyLong()))
                .thenReturn(Mockito.mock(TaskExecutionContext.class));
        Mockito.when(runner.reportTaskStatusAsync(Mockito.any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        SeaTunnelConfig config = new SeaTunnelConfig();
        config.getEngineConfig().setTaskExecutionThreadShareMode(mode);
        return new TaskExecutionService(
                runner,
                config,
                (InternalSerializationService) nodeEngine.getSerializationService());
    }

    @Test
    void connectorLinkageFailureReleasesPublishedGroupAndSkipsUnstartedTasks() throws Exception {
        TaskExecutionService child = newChildService(ThreadShareMode.PART);
        TaskGroupLocation location = newTaskGroupLocation();
        try {
            Task broken = Mockito.mock(Task.class);
            Mockito.when(broken.getTaskID()).thenReturn(1L);
            Mockito.when(broken.isThreadsShare()).thenReturn(true);
            Mockito.doThrow(new NoClassDefFoundError("connector dependency")).when(broken).init();
            Task sibling = Mockito.mock(Task.class);
            Mockito.when(sibling.getTaskID()).thenReturn(2L);
            TaskGroup group =
                    new TaskGroupDefaultImpl(location, "missing-jar", List.of(broken, sibling));
            TaskExecutionState result = deployLocalTask(child, group).get(5, TimeUnit.SECONDS);
            assertEquals(FAILED, result.getExecutionState());
            assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> child.getActiveExecutionContext(location));
            Assertions.assertNull(child.getExecutionContext(location).getClassLoaders());
            Mockito.verify(broken).close();
            Mockito.verify(sibling, Mockito.never()).init();
        } finally {
            child.shutdown();
        }
    }

    @Test
    void childReleasesPublishedGroupWhenBlockingStartupIsCancelledOrRejected() throws Exception {
        TaskExecutionService child = newChildService(ThreadShareMode.OFF);
        TaskGroupLocation location = newTaskGroupLocation();
        try {
            verifyChildCancelBeforeInit(child, location);
            ExecutorService workers = getField(child, "executorService");
            workers.shutdown();
            Task task = Mockito.mock(Task.class);
            Mockito.when(task.getTaskID()).thenReturn(1L);
            TaskGroup group = new TaskGroupDefaultImpl(location, "rejected", List.of(task));
            TaskExecutionState result = deployLocalTask(child, group).get(5, TimeUnit.SECONDS);
            assertEquals(FAILED, result.getExecutionState());
            assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> child.getActiveExecutionContext(location));
            Assertions.assertNull(child.getExecutionContext(location).getClassLoaders());
            Mockito.verify(task, Mockito.never()).init();
            Mockito.verify(task, Mockito.never()).close();
        } finally {
            child.shutdown();
        }
    }

    /**
     * A late checkpoint may still load connector classes after FINISHED. A lost cleanup cannot leak
     * those loaders across a replacement, and a delayed cleanup cannot release the new ones.
     */
    @Test
    void childRetainsCallbackLoadersUntilExactCleanupOrReplacement() throws Exception {
        TaskExecutionService child = newChildService(ThreadShareMode.OFF);
        TaskGroupLocation location = newTaskGroupLocation();
        try {
            Task task = Mockito.mock(Task.class);
            Mockito.when(task.getTaskID()).thenReturn(1L);
            Mockito.when(task.call()).thenReturn(ProgressState.DONE);
            TaskGroup group = new TaskGroupDefaultImpl(location, "retained", List.of(task));
            TaskExecutionState first = deployLocalTask(child, group).get(5, TimeUnit.SECONDS);
            assertEquals(FINISHED, first.getExecutionState());
            TaskGroupContext retained = child.getExecutionContext(location);
            Assertions.assertSame(
                    Thread.currentThread().getContextClassLoader(), retained.getClassLoader(1L));

            TaskExecutionState second = deployLocalTask(child, group).get(5, TimeUnit.SECONDS);
            assertEquals(FINISHED, second.getExecutionState());
            Assertions.assertNull(retained.getClassLoaders());
            child.notifyCleanTaskGroupContext(location, first.getExecutionId())
                    .toCompletableFuture()
                    .join();
            TaskGroupContext replacement = child.getExecutionContext(location);
            assertEquals(second.getExecutionId(), replacement.getExecutionId());
            Assertions.assertNotNull(replacement.getClassLoader(1L));

            child.notifyCleanTaskGroupContext(location, second.getExecutionId())
                    .toCompletableFuture()
                    .join();
            Assertions.assertNull(replacement.getClassLoaders());
            assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> child.getExecutionContext(location));
        } finally {
            child.shutdown();
        }
    }

    /** Reproduce two real cancels on the same child worker without racing the 50 ms promotion. */
    @ParameterizedTest
    @EnumSource(
            value = ThreadShareMode.class,
            names = {"ALL", "PART"})
    void childInterruptsEachCooperativeCallOnTheSameWorker(ThreadShareMode mode) throws Exception {
        TaskExecutionService child = newChildService(mode);
        TaskGroupRuntime runtime = getField(child, "runtime");
        LinkedBlockingDeque<TaskTracker> queue = runtime.sharedQueue();
        BlockingQueue<Future<?>> futures = new LinkedBlockingQueue<>();
        ExecutorService pool = getField(child, "executorService");
        TaskExecutionService.CooperativeTaskWorker worker =
                child
                .new CooperativeTaskWorker(
                        queue, child.new RunBusWorkSupplier(pool, queue), futures);
        TaskCallTimer timer = Mockito.mock(TaskCallTimer.class);
        ReflectionUtils.setField(worker, "timer", timer);
        TaskGroupLocation location = newTaskGroupLocation();
        try {
            verifyChildCancelBeforeInit(child, location);
            assertTrue(queue.isEmpty());

            Task queued = Mockito.mock(Task.class);
            Mockito.when(queued.getTaskID()).thenReturn(1L);
            Mockito.when(queued.isThreadsShare()).thenReturn(true);
            Future<TaskExecutionState> skipped =
                    deployLocalTask(
                            child, new TaskGroupDefaultImpl(location, "queued", List.of(queued)));
            child.cancelTaskGroup(location);
            Future<?> loop = pool.submit(worker);
            futures.add(loop);
            assertEquals(CANCELED, skipped.get(5, TimeUnit.SECONDS).getExecutionState());
            Mockito.verify(queued, Mockito.never()).call();
            Mockito.verify(queued).close();

            Thread shared = null;
            Long previous = null;
            for (int i = 0; i < 2; i++) {
                Task task = Mockito.mock(Task.class);
                Mockito.when(task.getTaskID()).thenReturn(1L);
                Mockito.when(task.isThreadsShare()).thenReturn(true);
                CompletableFuture<Thread> entered = new CompletableFuture<>();
                CountDownLatch interrupted = new CountDownLatch(1);
                Mockito.when(task.call())
                        .thenAnswer(
                                call -> {
                                    Assertions.assertFalse(Thread.currentThread().isInterrupted());
                                    entered.complete(Thread.currentThread());
                                    try {
                                        new CountDownLatch(1).await(20, TimeUnit.SECONDS);
                                        return ProgressState.DONE;
                                    } catch (InterruptedException expected) {
                                        interrupted.countDown();
                                        Thread.currentThread().interrupt();
                                        return ProgressState.MADE_PROGRESS;
                                    }
                                });
                Future<TaskExecutionState> result =
                        deployLocalTask(
                                child,
                                new TaskGroupDefaultImpl(location, "attempt-" + i, List.of(task)));
                Thread current = entered.get(5, TimeUnit.SECONDS);
                long execution = child.getActiveExecutionContext(location).getExecutionId();
                if (previous != null) {
                    Assertions.assertSame(shared, current);
                    child.cancelTaskGroup(location, previous);
                    Assertions.assertFalse(interrupted.await(100, TimeUnit.MILLISECONDS));
                    Assertions.assertFalse(current.isInterrupted());
                }
                child.cancelTaskGroup(location, execution);
                assertTrue(interrupted.await(5, TimeUnit.SECONDS));
                TaskExecutionState state = result.get(5, TimeUnit.SECONDS);
                assertEquals(CANCELED, state.getExecutionState());
                assertEquals(execution, state.getExecutionId());
                Mockito.verify(task).call();
                Mockito.verify(task).close();
                shared = current;
                previous = execution;
            }
            Task sibling = Mockito.mock(Task.class);
            Mockito.when(sibling.getTaskID()).thenReturn(2L);
            Mockito.when(sibling.isThreadsShare()).thenReturn(true);
            Mockito.when(sibling.call())
                    .thenReturn(ProgressState.MADE_PROGRESS, ProgressState.DONE);
            assertEquals(
                    FINISHED,
                    deployLocalTask(
                                    child,
                                    new TaskGroupDefaultImpl(
                                            newTaskGroupLocation(), "sibling", List.of(sibling)))
                            .get(5, TimeUnit.SECONDS)
                            .getExecutionState());
            Mockito.verify(sibling, Mockito.times(2)).call();
            Mockito.verify(sibling, Mockito.never()).close();
            Assertions.assertFalse(loop.isDone());

            verifyChildFailureAfterYield(child);
            verifyPromotedChildCancel(child, worker, timer, loop);
            assertTrue(queue.isEmpty());
        } finally {
            child.shutdown();
        }
    }

    private void verifyChildCancelBeforeInit(TaskExecutionService child, TaskGroupLocation location)
            throws Exception {
        Task beforeInit = Mockito.mock(Task.class);
        Mockito.when(beforeInit.getTaskID()).thenReturn(1L);
        Mockito.when(beforeInit.isThreadsShare()).thenReturn(true);
        Future<TaskExecutionState> early =
                child.deployLocalTask(
                        FLAKE_ID_GENERATOR.newId(),
                        new TaskGroupDefaultImpl(location, "before-init", List.of(beforeInit)),
                        new ConcurrentHashMap<>(),
                        new ConcurrentHashMap<>(),
                        () -> child.cancelTaskGroup(location),
                        failure -> {});
        assertEquals(CANCELED, early.get(5, TimeUnit.SECONDS).getExecutionState());
        Mockito.verify(beforeInit, Mockito.never()).init();
        Mockito.verify(beforeInit, Mockito.never()).close();
    }

    private void verifyChildFailureAfterYield(TaskExecutionService child) throws Exception {
        Task yielding = Mockito.mock(Task.class);
        Mockito.when(yielding.getTaskID()).thenReturn(1L);
        Mockito.when(yielding.isThreadsShare()).thenReturn(true);
        CountDownLatch queued = new CountDownLatch(1);
        Mockito.when(yielding.call())
                .thenAnswer(
                        call -> {
                            assertTrue(queued.await(5, TimeUnit.SECONDS));
                            return ProgressState.MADE_PROGRESS;
                        });
        Task failing = Mockito.mock(Task.class);
        Mockito.when(failing.getTaskID()).thenReturn(2L);
        Mockito.when(failing.isThreadsShare()).thenReturn(true);
        Mockito.when(failing.call()).thenThrow(new IllegalStateException("sibling failed"));
        Mockito.doThrow(new IllegalStateException("close failed")).when(failing).close();
        Future<TaskExecutionState> failed =
                deployLocalTask(
                        child,
                        new TaskGroupDefaultImpl(
                                newTaskGroupLocation(), "failure", List.of(yielding, failing)));
        queued.countDown();
        TaskExecutionState state = failed.get(5, TimeUnit.SECONDS);
        assertEquals(FAILED, state.getExecutionState());
        assertTrue(state.getThrowableMsg().contains("sibling failed"));
        Mockito.verify(yielding).call();
        Mockito.verify(failing).call();
        Mockito.verify(failing).close();
        Mockito.verify(yielding).close();
    }

    private void verifyPromotedChildCancel(
            TaskExecutionService child,
            TaskExecutionService.CooperativeTaskWorker worker,
            TaskCallTimer timer,
            Future<?> loop)
            throws Exception {
        TaskGroupLocation location = newTaskGroupLocation();
        // Simulate promotion deterministically. Cleanup must run without a stale interrupt
        // even when this worker exits instead of returning to the shared queue.
        Mockito.doAnswer(
                        call -> {
                            worker.exclusiveTaskTracker.set(call.getArgument(0));
                            return null;
                        })
                .when(timer)
                .timerStart(Mockito.any());
        SeaTunnelTask promoted = Mockito.mock(SeaTunnelTask.class);
        Mockito.when(promoted.getTaskID()).thenReturn(3L);
        Mockito.when(promoted.isThreadsShare()).thenReturn(true);
        CountDownLatch exclusive = new CountDownLatch(1);
        AtomicBoolean dirty = new AtomicBoolean(true);
        Mockito.doAnswer(
                        call -> {
                            dirty.set(Thread.currentThread().isInterrupted());
                            return null;
                        })
                .when(promoted)
                .cancelPendingRestore();
        Mockito.when(promoted.call())
                .thenReturn(ProgressState.MADE_PROGRESS)
                .thenAnswer(
                        call -> {
                            exclusive.countDown();
                            try {
                                new CountDownLatch(1).await(20, TimeUnit.SECONDS);
                                return ProgressState.DONE;
                            } catch (InterruptedException expected) {
                                Thread.currentThread().interrupt();
                                throw expected;
                            }
                        });
        Future<TaskExecutionState> last =
                deployLocalTask(
                        child, new TaskGroupDefaultImpl(location, "promoted", List.of(promoted)));
        assertTrue(exclusive.await(5, TimeUnit.SECONDS));
        child.cancelTaskGroup(location);
        assertEquals(CANCELED, last.get(5, TimeUnit.SECONDS).getExecutionState());
        loop.get(5, TimeUnit.SECONDS);
        Assertions.assertFalse(dirty.get());
        Mockito.verify(promoted, Mockito.times(2)).call();
        Mockito.verify(promoted).cancelPendingRestore();
        Mockito.verify(promoted).close();
    }

    @Test
    public void testCancel() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();

        long sleepTime = 300;

        AtomicBoolean stop = new AtomicBoolean(false);
        TestTask testTask1 = new TestTask(stop, sleepTime, true);
        TestTask testTask2 = new TestTask(stop, sleepTime, false);

        TaskGroupDefaultImpl ts =
                new TaskGroupDefaultImpl(
                        new TaskGroupLocation(jobId, pipeLineId, FLAKE_ID_GENERATOR.newId()),
                        "ts",
                        Lists.newArrayList(testTask1, testTask2));
        CompletableFuture<TaskExecutionState> completableFuture =
                deployLocalTask(taskExecutionService, ts);

        taskExecutionService.cancelTaskGroup(ts.getTaskGroupLocation());

        await().atMost(sleepTime + 10000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> assertEquals(CANCELED, completableFuture.get().getExecutionState()));
    }

    @Test
    public void testCancelBlockTask() throws InterruptedException {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();

        BlockTask testTask1 = new BlockTask();
        BlockTask testTask2 = new BlockTask();

        TaskGroupDefaultImpl ts =
                new TaskGroupDefaultImpl(
                        new TaskGroupLocation(jobId, pipeLineId, FLAKE_ID_GENERATOR.newId()),
                        "ts",
                        Lists.newArrayList(testTask1, testTask2));
        CompletableFuture<TaskExecutionState> completableFuture =
                deployLocalTask(taskExecutionService, ts);

        Thread.sleep(5000);

        taskExecutionService.cancelTaskGroup(ts.getTaskGroupLocation());

        await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> assertEquals(CANCELED, completableFuture.get().getExecutionState()));
    }

    @Test
    public void testFinish() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();

        long sleepTime = 300;

        AtomicBoolean stop = new AtomicBoolean(false);
        AtomicBoolean futureMark = new AtomicBoolean(false);
        TestTask testTask1 = new TestTask(stop, sleepTime, true);
        TestTask testTask2 = new TestTask(stop, sleepTime, false);

        final CompletableFuture<TaskExecutionState> completableFuture =
                deployLocalTask(
                        taskExecutionService,
                        new TaskGroupDefaultImpl(
                                new TaskGroupLocation(
                                        jobId, pipeLineId, FLAKE_ID_GENERATOR.newId()),
                                "ts",
                                Lists.newArrayList(testTask1, testTask2)));
        final CompletableFuture<TaskExecutionState> completionCallback =
                completableFuture.whenComplete((unused, throwable) -> futureMark.set(true));
        stop.set(true);

        await().atMost(sleepTime + 10000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            assertEquals(FINISHED, completionCallback.get().getExecutionState());
                        });
        assertTrue(futureMark.get());
    }

    @Test
    public void testClassloaderSplit() throws IOException {
        File console = File.createTempFile("console", ".jar");
        File fake = File.createTempFile("fake", ".jar");
        String consoleFile = console.toURI().toURL().toString();
        String fakeFile = fake.toURI().toURL().toString();

        TaskExecutionService taskExecutionService = server.getTaskExecutionService();

        long sleepTime = 300;

        AtomicBoolean stop = new AtomicBoolean(false);
        TestTask testTask1 = new TestTask(stop, sleepTime, true);
        TestTask testTask2 = new TestTask(stop, sleepTime, false);

        long jobId = System.currentTimeMillis();

        TaskGroupLocation location = new TaskGroupLocation(jobId, 1, 1);
        TaskGroupImmutableInformation taskGroupImmutableInformation =
                new TaskGroupImmutableInformation(
                        jobId,
                        FLAKE_ID_GENERATOR.newId(),
                        TaskGroupType.INTERMEDIATE_BLOCKING_QUEUE,
                        location,
                        "testClassloaderSplit",
                        Arrays.asList(
                                nodeEngine.getSerializationService().toData(testTask1),
                                nodeEngine.getSerializationService().toData(testTask2)),
                        Arrays.asList(
                                Collections.singleton(new URL(fakeFile)),
                                Collections.singleton(new URL(consoleFile))),
                        Arrays.asList(emptySet(), emptySet()));

        Data data = nodeEngine.getSerializationService().toData(taskGroupImmutableInformation);

        final TaskDeployState taskDeployState = taskExecutionService.deployTask(data);

        Assertions.assertEquals(TaskDeployState.success(), taskDeployState);

        TaskGroupContext taskGroupContext =
                taskExecutionService.getActiveExecutionContext(location);
        Assertions.assertIterableEquals(
                Collections.singleton(new URL(fakeFile)),
                taskGroupContext.getJars().get(testTask1.getTaskID()));
        Assertions.assertIterableEquals(
                Collections.singleton(new URL(consoleFile)),
                taskGroupContext.getJars().get(testTask2.getTaskID()));

        Assertions.assertIterableEquals(
                Collections.singletonList(new URL(fakeFile)),
                Arrays.asList(
                        ((URLClassLoader) taskGroupContext.getClassLoader(testTask1.getTaskID()))
                                .getURLs()));
        Assertions.assertIterableEquals(
                Collections.singletonList(new URL(consoleFile)),
                Arrays.asList(
                        ((URLClassLoader) taskGroupContext.getClassLoader(testTask2.getTaskID()))
                                .getURLs()));

        taskExecutionService.cancelTaskGroup(location);

        fake.delete();
        console.delete();
    }

    /**
     * Verifies that a partially constructed task group does not retain classloader references when
     * a later task cannot be deserialized.
     */
    @Test
    public void testDeployTaskReleasesClassLoadersWhenDeserializationFails() throws IOException {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        DefaultClassLoaderService classLoaderService =
                (DefaultClassLoaderService) server.getClassLoaderService();

        File testJar = File.createTempFile("failed-deployment", ".jar");
        testJar.deleteOnExit();
        URL testJarUrl = testJar.toURI().toURL();
        Set<URL> testJars = Collections.singleton(testJarUrl);
        long testJobId = System.currentTimeMillis();
        TestTask validTask = new TestTask(new AtomicBoolean(false), 300, true);
        TaskGroupImmutableInformation taskGroupImmutableInformation =
                new TaskGroupImmutableInformation(
                        testJobId,
                        FLAKE_ID_GENERATOR.newId(),
                        TaskGroupType.INTERMEDIATE_BLOCKING_QUEUE,
                        new TaskGroupLocation(testJobId, 1, 1),
                        "testDeployTaskReleasesClassLoadersWhenDeserializationFails",
                        Arrays.asList(
                                nodeEngine.getSerializationService().toData(validTask),
                                nodeEngine.getSerializationService().toData("not a task")),
                        Arrays.asList(testJars, testJars),
                        Arrays.asList(emptySet(), emptySet()));

        TaskDeployState taskDeployState =
                taskExecutionService.deployTask(taskGroupImmutableInformation);

        Assertions.assertFalse(taskDeployState.isSuccess());
        Assertions.assertThrows(
                TaskGroupContextNotFoundException.class,
                () ->
                        taskExecutionService.getActiveExecutionContext(
                                taskGroupImmutableInformation.getTaskGroupLocation()));
        Assertions.assertTrue(
                classLoaderService.queryClassLoaderById(testJobId, testJars).isPresent());
        Assertions.assertEquals(
                0, classLoaderService.queryClassLoaderReferenceCount(testJobId, testJars));
        testJar.delete();
    }

    /**
     * Verifies that a failure before context publication releases the acquired classloader and is
     * still reported to the master.
     */
    @Test
    public void testDeployTaskHandlesFailureBeforeContextPublication() throws IOException {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        WorkerTerminalReporter reporter = Mockito.mock(WorkerTerminalReporter.class);
        WorkerTerminalReporter current = getField(taskExecutionService, "terminalReporter");
        ReflectionUtils.setField(taskExecutionService, "terminalReporter", reporter);
        try {
            DefaultClassLoaderService classLoaderService =
                    (DefaultClassLoaderService) server.getClassLoaderService();

            File testJar = File.createTempFile("failed-context-publication", ".jar");
            testJar.deleteOnExit();
            URL testJarUrl = testJar.toURI().toURL();
            Set<URL> testJars = Collections.singleton(testJarUrl);
            long testJobId = System.currentTimeMillis();
            TaskGroupLocation location = new TaskGroupLocation(testJobId, 1, 1);
            Task task = new ContextInitializationFailureTask();
            TaskGroupImmutableInformation taskGroupImmutableInformation =
                    new TaskGroupImmutableInformation(
                            testJobId,
                            FLAKE_ID_GENERATOR.newId(),
                            TaskGroupType.DEFAULT,
                            location,
                            "testDeployTaskHandlesFailureBeforeContextPublication",
                            Collections.singletonList(
                                    nodeEngine.getSerializationService().toData(task)),
                            Collections.singletonList(testJars),
                            Collections.singletonList(emptySet()));

            TaskDeployState taskDeployState =
                    taskExecutionService.deployTask(taskGroupImmutableInformation);

            Assertions.assertEquals(TaskDeployState.success(), taskDeployState);
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> taskExecutionService.getActiveExecutionContext(location));
            Assertions.assertTrue(
                    classLoaderService.queryClassLoaderById(testJobId, testJars).isPresent());
            Assertions.assertEquals(
                    0, classLoaderService.queryClassLoaderReferenceCount(testJobId, testJars));
            Mockito.verify(reporter, Mockito.timeout(5000))
                    .report(
                            Mockito.eq(location),
                            Mockito.argThat(state -> state.getExecutionState() == FAILED));
            testJar.delete();
        } finally {
            ReflectionUtils.setField(taskExecutionService, "terminalReporter", current);
        }
    }

    /** Test task execution time is the same as the timer timeout */
    @Test
    public void testCriticalCallTime() throws InterruptedException {
        AtomicBoolean stopMark = new AtomicBoolean(false);
        CopyOnWriteArrayList<Long> stopTime = new CopyOnWriteArrayList<>();

        int count = 100;

        // Must be the same as the timer timeout
        int callTime = 50;

        // Create tasks with critical delays
        List<Task> criticalTask = buildStopTestTask(callTime, count, stopMark, stopTime);

        TaskExecutionService taskExecutionService = server.getTaskExecutionService();

        CompletableFuture<TaskExecutionState> taskCts =
                deployLocalTask(
                        taskExecutionService,
                        new TaskGroupDefaultImpl(
                                new TaskGroupLocation(
                                        jobId, pipeLineId, FLAKE_ID_GENERATOR.newId()),
                                "t1",
                                Lists.newArrayList(criticalTask)));

        // Run it for a while
        Thread.sleep(taskRunTime);

        // stop task
        stopMark.set(true);

        // Check all task ends right
        await().atMost(count * callTime, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> assertEquals(FINISHED, taskCts.get().getExecutionState()));

        // Check that each Task is only Done once
        assertEquals(count, stopTime.size());
    }

    @Test
    public void testThrowException() throws InterruptedException {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();

        AtomicBoolean stopMark = new AtomicBoolean(false);

        long t1Sleep = 100;
        long t2Sleep = 50;

        long lowLagSleep = 50;
        long highLagSleep = 300;

        List<Throwable> t1throwable = new ArrayList<>();
        ExceptionTestTask t1 = new ExceptionTestTask(t1Sleep, "t1", t1throwable);

        List<Throwable> t2throwable = new ArrayList<>();
        ExceptionTestTask t2 = new ExceptionTestTask(t2Sleep, "t2", t2throwable);

        // Create low lat tasks
        List<Task> lowLagTask =
                buildFixedTestTask(lowLagSleep, 10, stopMark, new CopyOnWriteArrayList<>());

        // Create high lat tasks
        List<Task> highLagTask =
                buildFixedTestTask(highLagSleep, 5, stopMark, new CopyOnWriteArrayList<>());

        List<Task> tasks = new ArrayList<>();
        tasks.addAll(highLagTask);
        tasks.addAll(lowLagTask);
        Collections.shuffle(tasks);

        CompletableFuture<TaskExecutionState> taskCts =
                deployLocalTask(
                        taskExecutionService,
                        new TaskGroupDefaultImpl(
                                new TaskGroupLocation(
                                        jobId, pipeLineId, FLAKE_ID_GENERATOR.newId()),
                                "ts",
                                Lists.newArrayList(tasks)));

        CompletableFuture<TaskExecutionState> t1c =
                deployLocalTask(
                        taskExecutionService,
                        new TaskGroupDefaultImpl(
                                new TaskGroupLocation(
                                        jobId, pipeLineId, FLAKE_ID_GENERATOR.newId()),
                                "t1",
                                Lists.newArrayList(t1)));

        CompletableFuture<TaskExecutionState> t2c =
                deployLocalTask(
                        taskExecutionService,
                        new TaskGroupDefaultImpl(
                                new TaskGroupLocation(
                                        jobId, pipeLineId, FLAKE_ID_GENERATOR.newId()),
                                "t2",
                                Lists.newArrayList(t2)));

        Thread.sleep(taskRunTime);

        t1throwable.add(new IOException());
        t2throwable.add(new IOException());

        await().atMost(t1Sleep + t2Sleep + 1000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            assertEquals(FAILED, t1c.get().getExecutionState());
                            assertEquals(FAILED, t2c.get().getExecutionState());
                        });

        stopMark.set(true);

        await().atMost(lowLagSleep * 10 + highLagSleep + 1000, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> assertEquals(FINISHED, taskCts.get().getExecutionState()));
    }

    @RepeatedTest(2)
    public void testDelay() throws InterruptedException {

        long lowLagSleep = 10;
        long highLagSleep = 300;

        AtomicBoolean stopMark = new AtomicBoolean(false);

        CopyOnWriteArrayList<Long> lowLagList = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<Long> highLagList = new CopyOnWriteArrayList<>();

        // Create low lat tasks
        List<Task> lowLagTask = buildFixedTestTask(lowLagSleep, 10, stopMark, lowLagList);

        // Create high lat tasks
        List<Task> highLagTask = buildFixedTestTask(highLagSleep, 5, stopMark, highLagList);

        List<Task> tasks = new ArrayList<>();
        tasks.addAll(highLagTask);
        tasks.addAll(lowLagTask);
        Collections.shuffle(tasks);

        TaskGroupDefaultImpl taskGroup =
                new TaskGroupDefaultImpl(
                        new TaskGroupLocation(jobId, pipeLineId, FLAKE_ID_GENERATOR.newId()),
                        "ts",
                        Lists.newArrayList(tasks));

        LOGGER.info("task size is : " + taskGroup.getTasks().size());

        TaskExecutionService taskExecutionService = server.getTaskExecutionService();

        CompletableFuture<TaskExecutionState> completableFuture =
                deployLocalTask(taskExecutionService, taskGroup);

        // stop tasks
        Thread.sleep(taskRunTime);
        stopMark.set(true);

        // Check all task ends right
        await().atMost(lowLagSleep * 100 + highLagSleep * 50, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> assertEquals(FINISHED, completableFuture.get().getExecutionState()));

        // Computation Delay
        double lowAvg = lowLagList.stream().mapToLong(x -> x).average().getAsDouble();
        double highAvg = highLagList.stream().mapToLong(x -> x).average().getAsDouble();

        assertTrue(lowAvg < highLagSleep * 5);

        LOGGER.info("lowAvg : " + lowAvg);
        LOGGER.info("highAvg : " + highAvg);
    }

    /**
     * Verifies that {@link TaskExecutionService#deployTask(Data)} is idempotent when the
     * TaskGroupLocation is already present in {@code executionContexts} (task actively running).
     *
     * <p>During master failover, the new master restores job state from the IMap and calls {@code
     * deployTask()} for every task group it finds in RUNNING or DEPLOYING state. Those task groups
     * may still be executing on the worker. Before this fix a second {@code deployTask()} call for
     * the same location threw {@code RuntimeException("TaskGroupLocation: ... already exists")},
     * causing the job to enter an infinite FAILED/restore loop. After this fix the call returns
     * {@link TaskDeployState#success()} without interrupting the running task, allowing the master
     * to reconnect normally.
     */
    @Test
    public void testDeployTaskIdempotentWhenAlreadyRunning() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();

        AtomicBoolean stop = new AtomicBoolean(false);
        TestTask testTask1 = new TestTask(stop, 500, true);
        TestTask testTask2 = new TestTask(stop, 500, false);

        long testJobId = System.currentTimeMillis();
        TaskGroupLocation location = new TaskGroupLocation(testJobId, 1, 1);

        TaskGroupImmutableInformation info =
                new TaskGroupImmutableInformation(
                        testJobId,
                        FLAKE_ID_GENERATOR.newId(),
                        TaskGroupType.INTERMEDIATE_BLOCKING_QUEUE,
                        location,
                        "idempotency-test",
                        Arrays.asList(
                                nodeEngine.getSerializationService().toData(testTask1),
                                nodeEngine.getSerializationService().toData(testTask2)),
                        Arrays.asList(emptySet(), emptySet()),
                        Arrays.asList(emptySet(), emptySet()));

        Data data = nodeEngine.getSerializationService().toData(info);

        // First deploy — must succeed normally.
        TaskDeployState firstResult = taskExecutionService.deployTask(data);
        assertEquals(TaskDeployState.success(), firstResult);
        Assertions.assertNotNull(taskExecutionService.getActiveExecutionContext(location));

        // Second deploy while task is still active — simulates master-failover re-deploy.
        // Before this fix this threw RuntimeException("TaskGroupLocation: ... already exists").
        TaskDeployState secondResult = taskExecutionService.deployTask(data);
        assertEquals(TaskDeployState.success(), secondResult);

        // The original task group must still be active — not interrupted by the second deploy.
        Assertions.assertNotNull(taskExecutionService.getActiveExecutionContext(location));

        stop.set(true);
        taskExecutionService.cancelTaskGroup(location);
    }

    @Test
    public void testStaleTaskDoneCleansOnlyOwnedGenerationResources() throws Exception {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation location = newTaskGroupLocation();
        Task oldTask = new TestTask(new AtomicBoolean(true), 0, true);
        TaskGroup oldTaskGroup =
                new TaskGroupDefaultImpl(location, "old-generation", Lists.newArrayList(oldTask));
        TaskGroup newTaskGroup =
                new TaskGroupDefaultImpl(
                        location,
                        "new-generation",
                        Lists.newArrayList(new TestTask(new AtomicBoolean(true), 0, true)));
        // The shared service can still be cleaning up deployments from another test.
        long oldExecutionId = FLAKE_ID_GENERATOR.newId();
        long newExecutionId = FLAKE_ID_GENERATOR.newId();
        TaskGroupContext oldContext = newTaskGroupContext(oldExecutionId, oldTaskGroup);
        TaskGroupContext newContext = newTaskGroupContext(newExecutionId, newTaskGroup);
        CompletableFuture<Void> oldCancellationFuture = new CompletableFuture<>();
        CompletableFuture<Void> newCancellationFuture = new CompletableFuture<>();
        CompletableFuture<TaskExecutionState> oldResultFuture = new CompletableFuture<>();
        TaskExecutionService.TaskGroupExecutionTracker oldTracker =
                taskExecutionService
                .new TaskGroupExecutionTracker(oldCancellationFuture, oldContext, oldResultFuture);

        CompletableFuture<?> oldAsyncFuture = new CompletableFuture<>();
        CompletableFuture<?> newAsyncFuture = new CompletableFuture<>();
        Set<Future<?>> oldAsyncFutures = ConcurrentHashMap.newKeySet();
        Set<Future<?>> newAsyncFutures = ConcurrentHashMap.newKeySet();
        oldAsyncFutures.add(oldAsyncFuture);
        newAsyncFutures.add(newAsyncFuture);
        TaskLocation oldTaskLocation = new TaskLocation(location, oldTask.getTaskID(), 0);
        TaskLocation newTaskLocation =
                new TaskLocation(
                        location, newTaskGroup.getTasks().iterator().next().getTaskID(), 0);
        ScheduledFuture<?> oldTimerFlushFuture = newPendingScheduledFuture();
        ScheduledFuture<?> newTimerFlushFuture = newPendingScheduledFuture();
        ConcurrentMap<TaskLocation, ScheduledFuture<?>> oldTimerFlushFutures =
                new ConcurrentHashMap<>();
        ConcurrentMap<TaskLocation, ScheduledFuture<?>> newTimerFlushFutures =
                new ConcurrentHashMap<>();
        oldTimerFlushFutures.put(oldTaskLocation, oldTimerFlushFuture);
        newTimerFlushFutures.put(newTaskLocation, newTimerFlushFuture);

        ConcurrentMap<TaskGroupLocation, TaskGroupContext> executionContexts =
                getField(taskExecutionService, "executionContexts");
        ConcurrentMap<TaskGroupLocation, TaskGroupContext> finishedExecutionContexts =
                getField(taskExecutionService, "finishedExecutionContexts");
        ConcurrentMap<TaskGroupContext, CompletableFuture<Void>> cancellationFutures =
                getField(taskExecutionService, "cancellationFutures");
        ConcurrentMap<TaskGroupContext, Set<Future<?>>> asyncFutures =
                getField(taskExecutionService, "asyncTasks");
        ConcurrentMap<TaskGroupContext, ConcurrentMap<TaskLocation, ScheduledFuture<?>>>
                timerFlushFutures = getField(taskExecutionService, "timerFlushFutures");
        executionContexts.put(location, newContext);
        cancellationFutures.put(oldContext, oldCancellationFuture);
        cancellationFutures.put(newContext, newCancellationFuture);
        asyncFutures.put(oldContext, oldAsyncFutures);
        asyncFutures.put(newContext, newAsyncFutures);
        timerFlushFutures.put(oldContext, oldTimerFlushFutures);
        timerFlushFutures.put(newContext, newTimerFlushFutures);

        try {
            // A previous fixture used ID 1: its late cleanup must not own this fixture's timers.
            Task previousTask = new TestTask(new AtomicBoolean(true), 0, true);
            TaskGroup previousGroup =
                    new TaskGroupDefaultImpl(
                            newTaskGroupLocation(),
                            "previous-test",
                            Lists.newArrayList(previousTask));
            TaskGroupContext previousContext = newTaskGroupContext(1L, previousGroup);
            TaskExecutionService.TaskGroupExecutionTracker previousTracker =
                    taskExecutionService
                    .new TaskGroupExecutionTracker(
                            new CompletableFuture<>(), previousContext, new CompletableFuture<>());
            previousTracker.taskDone(previousTask);
            Mockito.verify(oldTimerFlushFuture, Mockito.never()).cancel(false);
            // A delayed worker cancellation can arrive after a replacement has occupied this
            // location.
            taskExecutionService.cancelTaskGroup(location, oldExecutionId);
            Assertions.assertFalse(newCancellationFuture.isCancelled());
            oldTracker.taskDone(oldTask);

            Assertions.assertSame(newContext, executionContexts.get(location));
            Assertions.assertFalse(finishedExecutionContexts.containsKey(location));
            assertEquals(oldExecutionId, oldContext.getExecutionId());
            assertEquals(newExecutionId, newContext.getExecutionId());
            Assertions.assertNull(oldContext.getClassLoaders());
            Assertions.assertNotNull(newContext.getClassLoaders());
            Assertions.assertTrue(oldAsyncFuture.isCancelled());
            Mockito.verify(oldTimerFlushFuture).cancel(false);
            Assertions.assertFalse(newCancellationFuture.isCancelled());
            Assertions.assertFalse(cancellationFutures.containsKey(oldContext));
            Assertions.assertSame(newCancellationFuture, cancellationFutures.get(newContext));
            Assertions.assertFalse(newAsyncFuture.isCancelled());
            Mockito.verify(newTimerFlushFuture, Mockito.never()).cancel(false);
            assertEquals(FINISHED, oldResultFuture.get().getExecutionState());
            taskExecutionService.cancelTaskGroup(location, newExecutionId);
            Assertions.assertTrue(newCancellationFuture.isCancelled());
        } finally {
            executionContexts.remove(location);
            cancellationFutures.remove(newContext);
            asyncFutures.remove(newContext);
            timerFlushFutures.remove(newContext);
            newAsyncFuture.cancel(true);
        }
    }

    @Test
    void reportingWithoutAMasterAddressDoesNotCreateAnInvocation() {
        NodeEngineImpl node = Mockito.mock(NodeEngineImpl.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(node.getMasterAddress()).thenReturn(null);
        WorkerTerminalReporter reporter = new WorkerTerminalReporter(node, () -> true);
        TaskGroupLocation location = newTaskGroupLocation();
        Assertions.assertThrows(
                JobRestoreInProgressException.class,
                () ->
                        reporter.sendTaskStatus(
                                location, new TaskExecutionState(location, FINISHED)));
        Mockito.verify(node, Mockito.never()).getOperationService();
    }

    /**
     * Finish the original execution synchronously inside cancel and leave its terminal pending. A
     * delayed reply cannot force the Master to wait for a child that already stopped.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void cancelResponseUsesTheCorrectObservationForEachBackend(boolean isolated) throws Exception {
        TaskGroupLocation location = newTaskGroupLocation();
        long executionId = 41L;
        String sequence = "original";
        SeaTunnelServer worker = Mockito.mock(SeaTunnelServer.class);
        TaskExecutionService tasks = Mockito.spy(server.getTaskExecutionService());
        if (isolated) {
            // The parent Worker delegates execution and has no local task runtime.
            ReflectionUtils.setField(tasks, TaskExecutionService.class, "runtime", null);
        }
        Mockito.when(worker.getTaskExecutionService()).thenReturn(tasks);
        Mockito.doNothing().when(tasks).closeAllocation(sequence, location, executionId);
        AtomicReference<Object> observed = new AtomicReference<>(Boolean.TRUE);
        Mockito.doAnswer(call -> observed.get()).when(tasks).probeExecution(location, executionId);
        Mockito.doAnswer(
                        call -> {
                            observed.set(executionId);
                            return null;
                        })
                .when(tasks)
                .cancelTaskGroup(location, executionId);

        CancelTaskOperation cancel = new CancelTaskOperation(location, executionId, sequence);
        cancel.setService(worker);
        cancel.runInternal();

        assertEquals(!isolated, cancel.getResponse());
        var order = Mockito.inOrder(tasks);
        order.verify(tasks).closeAllocation(sequence, location, executionId);
        if (isolated) {
            order.verify(tasks).cancelTaskGroup(location, executionId);
            order.verify(tasks).probeExecution(location, executionId);
        } else {
            order.verify(tasks).probeExecution(location, executionId);
            order.verify(tasks).cancelTaskGroup(location, executionId);
        }
    }

    @Test
    void takeoverWaitsForTheExactThreadExecutionUntilTerminalAcknowledgement() throws Exception {
        TaskExecutionService tasks = server.getTaskExecutionService();
        WorkerTerminalReporter current = getField(tasks, "terminalReporter");
        WorkerTerminalReporter reporter = Mockito.spy(current);
        ReflectionUtils.setField(tasks, "terminalReporter", reporter);
        try {
            TaskGroupLocation location = newTaskGroupLocation();
            CountDownLatch reporting = new CountDownLatch(1);
            CountDownLatch acknowledged = new CountDownLatch(1);
            Mockito.doThrow(new HazelcastOverloadException("No call ID before takeover"))
                    .doThrow(new RetryableHazelcastException("Target left during master election"))
                    .doAnswer(
                            call -> {
                                reporting.countDown();
                                assertTrue(acknowledged.await(15, TimeUnit.SECONDS));
                                return null;
                            })
                    .when(reporter)
                    .sendTaskStatus(Mockito.eq(location), Mockito.any());
            TaskGroup group =
                    new TaskGroupDefaultImpl(
                            location,
                            "terminal-in-flight",
                            List.of(new TestTask(new AtomicBoolean(true), 0, true)));
            TaskExecutionState terminal = deployLocalTask(tasks, group).get(15, TimeUnit.SECONDS);
            try {
                assertEquals(FINISHED, terminal.getExecutionState());
                assertTrue(reporting.await(10, TimeUnit.SECONDS));
                assertEquals(terminal.getExecutionId(), tasks.probeExecution(location));
                Assertions.assertThrows(
                        TaskGroupContextNotFoundException.class,
                        () -> tasks.getActiveExecutionContext(location));
            } finally {
                acknowledged.countDown();
                tasks.notifyCleanTaskGroupContext(location, terminal.getExecutionId());
            }
            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertEquals(false, tasks.probeExecution(location)));
            Mockito.verify(reporter, Mockito.times(3)).sendTaskStatus(location, terminal);
        } finally {
            ReflectionUtils.setField(tasks, "terminalReporter", current);
        }
    }

    @Test
    void delayedCleanupSurvivesRestoreAndOnlyRemovesItsOriginalExecution() {
        TaskExecutionService tasks = server.getTaskExecutionService();
        TaskGroupLocation location = newTaskGroupLocation();
        PipelineLocation pipeline = location.getPipelineLocation();
        Address worker = tasks.getNodeEngine().getThisAddress();
        var member = tasks.getNodeEngine().getLocalMember().getUuid();
        long first = FLAKE_ID_GENERATOR.newId();
        long replacement = FLAKE_ID_GENERATOR.newId();
        TaskGroupContext context =
                newTaskGroupContext(
                        replacement,
                        new TaskGroupDefaultImpl(
                                location,
                                "replacement",
                                Lists.newArrayList(
                                        new TestTask(new AtomicBoolean(true), 0, true))));
        ConcurrentMap<TaskGroupLocation, TaskGroupContext> finished =
                getField(tasks, "finishedExecutionContexts");
        IMap<PipelineLocation, PipelineCleanupRecord> pending =
                tasks.getNodeEngine()
                        .getHazelcastInstance()
                        .getMap(Constant.IMAP_PENDING_PIPELINE_CLEANUP);
        CoordinatorService coordinator = server.getCoordinatorService();
        PipelineCleanupRecord record =
                new PipelineCleanupRecord(
                        pipeline,
                        PipelineStatus.FAILED,
                        false,
                        Collections.emptyMap(),
                        Collections.emptySet(),
                        false,
                        System.currentTimeMillis(),
                        0L,
                        0);
        try {
            finished.put(location, context);
            pending.put(
                    pipeline,
                    record.withPendingExecutions(
                            Set.of(
                                    new PipelineCleanupRecord.Target(
                                            location,
                                            first,
                                            worker,
                                            SlotProfile.newAllocationSequence(member)))));
            coordinator.cleanupPendingPipelineCleanupForRestore(location.getJobId());
            PipelineCleanupRecord retry = pending.get(pipeline);
            Assertions.assertNotNull(retry);
            Assertions.assertTrue(retry.isMetricsImapCleaned());
            coordinator.processPendingPipelineCleanup(pipeline, retry);
            Assertions.assertFalse(pending.containsKey(pipeline));
            Assertions.assertSame(context, finished.get(location));

            PipelineCleanupRecord matching =
                    retry.withPendingExecutions(
                            Set.of(
                                    new PipelineCleanupRecord.Target(
                                            location,
                                            replacement,
                                            worker,
                                            SlotProfile.newAllocationSequence(member))));
            // Simulate a scan between durable registration and the metrics history write.
            matching.setAwaitingArchive(matching.getPendingExecutions());
            pending.put(pipeline, matching);
            coordinator.processPendingPipelineCleanup(pipeline, pending.get(pipeline));
            Assertions.assertSame(context, finished.get(location));
            Assertions.assertEquals(matching, pending.get(pipeline));
            PipelineCleanupRecord archived = matching.afterArchive(matching.getPendingExecutions());
            Assertions.assertTrue(pending.replace(pipeline, matching, archived));
            coordinator.processPendingPipelineCleanup(pipeline, archived);
            Assertions.assertFalse(pending.containsKey(pipeline));
            Assertions.assertFalse(finished.containsKey(location));
        } finally {
            pending.remove(pipeline);
            finished.remove(location, context);
        }
    }

    @Test
    public void testTaskGroupContextEqualityUsesExecutionId() {
        TaskGroup taskGroup =
                new TaskGroupDefaultImpl(
                        newTaskGroupLocation(), "same-fields", Collections.emptyList());
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        ConcurrentHashMap<Long, Collection<URL>> jars = new ConcurrentHashMap<>();
        TaskGroupContext first = new TaskGroupContext(1L, taskGroup, classLoaders, jars);
        TaskGroupContext sameExecution = new TaskGroupContext(1L, taskGroup, classLoaders, jars);
        // Long.hashCode(1L) and Long.hashCode(1L << 32) are both 1. Different executions must
        // remain distinct even when their hash codes collide.
        TaskGroupContext differentExecution =
                new TaskGroupContext(1L << 32, taskGroup, classLoaders, jars);
        Map<TaskGroupContext, String> contexts = new ConcurrentHashMap<>();
        contexts.put(first, "first");
        contexts.put(sameExecution, "same-execution");
        contexts.put(differentExecution, "different-execution");

        assertEquals(first, sameExecution);
        assertEquals(first.hashCode(), sameExecution.hashCode());
        Assertions.assertNotEquals(first, differentExecution);
        assertEquals(first.hashCode(), differentExecution.hashCode());
        assertEquals(2, contexts.size());
        assertEquals("same-execution", contexts.get(first));
        assertEquals("different-execution", contexts.get(differentExecution));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void lateEnumeratorErrorDoesNotFailReplacement(boolean restore) throws Exception {
        TaskExecutionService tasks =
                Mockito.mock(TaskExecutionService.class, Mockito.CALLS_REAL_METHODS);
        TaskServices services = Mockito.mock(TaskServices.class);
        Mockito.when(services.getTaskExecutionService()).thenReturn(tasks);
        ConcurrentMap<TaskGroupLocation, TaskGroupContext> active = new ConcurrentHashMap<>();
        ConcurrentMap<TaskGroupContext, Set<Future<?>>> pending = new ConcurrentHashMap<>();
        ReflectionUtils.setField(tasks, "executionContexts", active);
        ReflectionUtils.setField(tasks, "asyncTasks", pending);
        TaskGroupLocation location = newTaskGroupLocation();
        TaskLocation target = new TaskLocation(location, 1L, 0);
        TaskExecutionContext sender = Mockito.mock(TaskExecutionContext.class);
        SourceSplitEnumeratorTask<?> enumerator = Mockito.mock(SourceSplitEnumeratorTask.class);
        Mockito.when(enumerator.getTaskID()).thenReturn(target.getTaskID());
        Mockito.when(enumerator.getExecutionContext()).thenReturn(sender);
        TaskGroup group = new TaskGroupDefaultImpl(location, "enumerator", List.of(enumerator));
        TaskGroupContext first = newTaskGroupContext(1L, group);
        TaskGroupContext replacement = newTaskGroupContext(2L, group);
        active.put(location, first);
        pending.put(first, ConcurrentHashMap.newKeySet());
        Mockito.doAnswer(
                        call -> {
                            call.<Runnable>getArgument(1).run();
                            return null;
                        })
                .when(tasks)
                .asyncExecuteFunction(Mockito.same(first), Mockito.any(Runnable.class));

        // The first call fails while still active. On the next call cancellation and a
        // replacement deployment win just before connector cleanup returns an error.
        AtomicBoolean retry = new AtomicBoolean();
        Answer<Void> fail =
                call -> {
                    if (retry.getAndSet(true)) {
                        pending.remove(first);
                        active.put(location, replacement);
                        pending.put(replacement, ConcurrentHashMap.newKeySet());
                    }
                    throw new IllegalStateException("enumerator failed");
                };
        TracingOperation operation;
        if (restore) {
            Mockito.doAnswer(fail).when(enumerator).restoreState(Mockito.anyList());
            operation = new NotifyTaskRestoreOperation(target, List.of());
        } else {
            Mockito.doAnswer(fail)
                    .when(enumerator)
                    .receivedReader(Mockito.eq(target), Mockito.any());
            operation = new SourceRegisterOperation(target, target);
        }
        operation.setService(services);
        operation.run();
        Mockito.verify(sender).sendToMaster(Mockito.any(CheckpointErrorReportOperation.class));
        operation.run();
        assertTrue(tasks.isActiveExecution(replacement));
        Mockito.verify(sender, Mockito.times(1))
                .sendToMaster(Mockito.any(CheckpointErrorReportOperation.class));
    }

    @Test
    void cancelQueuedAndRunningSnapshotsWithoutReleasingLiveState() throws Exception {
        JobProcessRunner runner = Mockito.mock(JobProcessRunner.class);
        Mockito.doCallRealMethod().when(runner).runReaderSnapshot(Mockito.any());
        Semaphore snapshots = new Semaphore(1, true);
        ReflectionUtils.setField(runner, "snapshots", snapshots);
        TaskExecutionService child =
                new TaskExecutionService(
                        runner,
                        new SeaTunnelConfig(),
                        (InternalSerializationService) nodeEngine.getSerializationService());
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch next = new CountDownLatch(1);
        AtomicBoolean canceledReaderRan = new AtomicBoolean();
        try {
            Task reader = Mockito.mock(SourceSeaTunnelTask.class);
            CompletableFuture<Void> first = new CompletableFuture<>();
            CompletableFuture<Void> queued = new CompletableFuture<>();
            TaskGroupContext a = registerSnapshot(child, first);
            TaskGroupContext b = registerSnapshot(child, queued);
            TaskGroupContext c = registerSnapshot(child, new CompletableFuture<>());
            child.asyncExecuteBarrier(
                    a,
                    reader,
                    () -> {
                        entered.countDown();
                        try {
                            release.await(20, TimeUnit.SECONDS);
                        } catch (InterruptedException canceled) {
                            interrupted.countDown();
                            // Simulate a connector releasing its state after cancellation.
                            try {
                                release.await(20, TimeUnit.SECONDS);
                            } catch (InterruptedException again) {
                                Thread.currentThread().interrupt();
                            }
                        }
                    });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            child.asyncExecuteBarrier(b, reader, () -> canceledReaderRan.set(true));
            await().atMost(5, TimeUnit.SECONDS).until(snapshots::hasQueuedThreads);
            queued.cancel(true);
            await().atMost(5, TimeUnit.SECONDS).until(() -> !snapshots.hasQueuedThreads());
            first.cancel(true);
            assertTrue(interrupted.await(5, TimeUnit.SECONDS));
            Assertions.assertFalse(child.isActiveExecution(a));
            assertTrue(child.isActiveExecution(c));
            assertEquals(0, snapshots.availablePermits());
            child.asyncExecuteBarrier(c, reader, next::countDown);
            await().atMost(5, TimeUnit.SECONDS).until(snapshots::hasQueuedThreads);
            release.countDown();
            assertTrue(next.await(5, TimeUnit.SECONDS));
            Assertions.assertFalse(canceledReaderRan.get());
            await().atMost(5, TimeUnit.SECONDS).until(() -> snapshots.availablePermits() == 1);
        } finally {
            release.countDown();
            child.shutdown();
        }
    }

    private TaskGroupContext registerSnapshot(
            TaskExecutionService child, CompletableFuture<Void> cancellation) {
        TaskGroupLocation location = newTaskGroupLocation();
        TaskGroup group =
                new TaskGroupDefaultImpl(
                        location,
                        "snapshot",
                        List.of(new TestTask(new AtomicBoolean(true), 0, true)));
        TaskGroupContext context = newTaskGroupContext(FLAKE_ID_GENERATOR.newId(), group);
        ConcurrentMap<TaskGroupLocation, TaskGroupContext> active =
                getField(child, "executionContexts");
        active.put(location, context);
        ConcurrentMap<TaskGroupContext, Set<Future<?>>> tasks = getField(child, "asyncTasks");
        tasks.put(context, ConcurrentHashMap.newKeySet());
        child.new TaskGroupExecutionTracker(cancellation, context, new CompletableFuture<>());
        return context;
    }

    @Test
    public void testStaleFailedTaskDoneCleansOnlyOwnedGenerationResources() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation location = newTaskGroupLocation();
        Task oldTask1 = new TestTask(new AtomicBoolean(true), 0, true);
        Task oldTask2 = new TestTask(new AtomicBoolean(true), 0, true);
        TaskGroup oldTaskGroup =
                new TaskGroupDefaultImpl(
                        location, "old-generation", Lists.newArrayList(oldTask1, oldTask2));
        TaskGroup newTaskGroup =
                new TaskGroupDefaultImpl(
                        location,
                        "new-generation",
                        Lists.newArrayList(new TestTask(new AtomicBoolean(true), 0, true)));
        TaskGroupContext oldContext = newTaskGroupContext(FLAKE_ID_GENERATOR.newId(), oldTaskGroup);
        TaskGroupContext newContext = newTaskGroupContext(FLAKE_ID_GENERATOR.newId(), newTaskGroup);
        CompletableFuture<Void> oldCancellationFuture = new CompletableFuture<>();
        CompletableFuture<TaskExecutionState> oldResultFuture = new CompletableFuture<>();
        TaskExecutionService.TaskGroupExecutionTracker oldTracker =
                taskExecutionService
                .new TaskGroupExecutionTracker(oldCancellationFuture, oldContext, oldResultFuture);

        CompletableFuture<?> oldAsyncFuture = new CompletableFuture<>();
        CompletableFuture<?> newAsyncFuture = new CompletableFuture<>();
        Set<Future<?>> oldAsyncFutures = ConcurrentHashMap.newKeySet();
        Set<Future<?>> newAsyncFutures = ConcurrentHashMap.newKeySet();
        oldAsyncFutures.add(oldAsyncFuture);
        newAsyncFutures.add(newAsyncFuture);
        ScheduledFuture<?> oldTimerFlushFuture = newPendingScheduledFuture();
        ScheduledFuture<?> newTimerFlushFuture = newPendingScheduledFuture();
        ConcurrentMap<TaskLocation, ScheduledFuture<?>> oldTimerFlushFutures =
                new ConcurrentHashMap<>();
        ConcurrentMap<TaskLocation, ScheduledFuture<?>> newTimerFlushFutures =
                new ConcurrentHashMap<>();
        oldTimerFlushFutures.put(
                new TaskLocation(location, oldTask1.getTaskID(), 0), oldTimerFlushFuture);
        newTimerFlushFutures.put(
                new TaskLocation(
                        location, newTaskGroup.getTasks().iterator().next().getTaskID(), 0),
                newTimerFlushFuture);

        ConcurrentMap<TaskGroupLocation, TaskGroupContext> executionContexts =
                getField(taskExecutionService, "executionContexts");
        ConcurrentMap<TaskGroupContext, Set<Future<?>>> asyncFutures =
                getField(taskExecutionService, "asyncTasks");
        ConcurrentMap<TaskGroupContext, ConcurrentMap<TaskLocation, ScheduledFuture<?>>>
                timerFlushFutures = getField(taskExecutionService, "timerFlushFutures");
        executionContexts.put(location, newContext);
        asyncFutures.put(oldContext, oldAsyncFutures);
        asyncFutures.put(newContext, newAsyncFutures);
        timerFlushFutures.put(oldContext, oldTimerFlushFutures);
        timerFlushFutures.put(newContext, newTimerFlushFutures);

        try {
            oldTracker.exception(new RuntimeException("stale generation task failed"));
            oldTracker.taskDone(oldTask1);

            Assertions.assertSame(newContext, executionContexts.get(location));
            Assertions.assertTrue(oldAsyncFuture.isCancelled());
            Mockito.verify(oldTimerFlushFuture).cancel(false);
            Assertions.assertFalse(newAsyncFuture.isCancelled());
            Mockito.verify(newTimerFlushFuture, Mockito.never()).cancel(false);
            Assertions.assertFalse(oldResultFuture.isDone());
        } finally {
            executionContexts.remove(location);
            oldTracker.taskDone(oldTask2);
            asyncFutures.remove(newContext);
            timerFlushFutures.remove(newContext);
            newAsyncFuture.cancel(true);
        }
    }

    public List<Task> buildFixedTestTask(
            long callTime, long count, AtomicBoolean stopMart, CopyOnWriteArrayList<Long> lagList) {
        List<Task> taskQueue = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            taskQueue.add(
                    new FixedCallTestTimeTask(callTime, callTime + "t" + i, stopMart, lagList));
        }
        return taskQueue;
    }

    private TaskGroupLocation newTaskGroupLocation() {
        return new TaskGroupLocation(
                System.currentTimeMillis(), pipeLineId, FLAKE_ID_GENERATOR.newId());
    }

    private static TaskGroupContext newTaskGroupContext(long executionId, TaskGroup taskGroup) {
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        ConcurrentHashMap<Long, Collection<URL>> jars = new ConcurrentHashMap<>();
        taskGroup
                .getTasks()
                .forEach(
                        task -> {
                            classLoaders.put(
                                    task.getTaskID(),
                                    Thread.currentThread().getContextClassLoader());
                            jars.put(task.getTaskID(), Collections.emptyList());
                        });
        return new TaskGroupContext(executionId, taskGroup, classLoaders, jars);
    }

    private static ScheduledFuture<?> newPendingScheduledFuture() {
        ScheduledFuture<?> future = Mockito.mock(ScheduledFuture.class);
        Mockito.when(future.isDone()).thenReturn(false);
        return future;
    }

    @SuppressWarnings("unchecked")
    private static <T> T getField(Object target, String fieldName) {
        return (T)
                ReflectionUtils.getField(target, fieldName)
                        .orElseThrow(
                                () ->
                                        new AssertionError(
                                                "Field " + fieldName + " not found on " + target));
    }

    public List<Task> buildStopTestTask(
            long callTime,
            long count,
            AtomicBoolean stopMart,
            CopyOnWriteArrayList<Long> stopList) {
        List<Task> taskQueue = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            taskQueue.add(new StopTimeTestTask(callTime, stopList, stopMart));
        }
        return taskQueue;
    }

    @Test
    public void testRegisterTimerFlushRejectsNonPositiveInterval() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation groupLocation = new TaskGroupLocation(jobId, pipeLineId, 200L);
        TaskLocation taskLocation = new TaskLocation(groupLocation, 1L, 1);

        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> taskExecutionService.registerTimerFlushTask(taskLocation, () -> {}, 0L));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> taskExecutionService.registerTimerFlushTask(taskLocation, () -> {}, -1L));
    }

    @Test
    public void testRegisterAndCloseTimerFlushTask() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation groupLocation = new TaskGroupLocation(jobId, pipeLineId, 201L);
        TaskLocation taskLocation = new TaskLocation(groupLocation, 1L, 1);
        TaskGroupContext context = installTestContext(taskExecutionService, groupLocation);

        try {
            ScheduledFuture<?> future =
                    taskExecutionService.registerTimerFlushTask(taskLocation, () -> {}, 1_000L);
            Assertions.assertNotNull(future);
            Assertions.assertFalse(future.isCancelled());

            taskExecutionService.closeTimerFlushTask(taskLocation);
            Assertions.assertTrue(future.isCancelled());

            // Closing the last timer must not detach the deployment-level bucket. The owning
            // tracker is the only component allowed to remove that bucket during final cleanup.
            ConcurrentMap<TaskGroupContext, ConcurrentMap<TaskLocation, ScheduledFuture<?>>>
                    timerFlushFutures = getField(taskExecutionService, "timerFlushFutures");
            Assertions.assertTrue(timerFlushFutures.containsKey(context));
            Assertions.assertTrue(timerFlushFutures.get(context).isEmpty());

            // closing again is idempotent
            Assertions.assertDoesNotThrow(
                    () -> taskExecutionService.closeTimerFlushTask(taskLocation));
        } finally {
            removeTestContext(taskExecutionService, groupLocation, context);
        }
    }

    @Test
    public void testReRegisterTimerFlushCancelsPreviousFuture() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation groupLocation = new TaskGroupLocation(jobId, pipeLineId, 202L);
        TaskLocation taskLocation = new TaskLocation(groupLocation, 1L, 1);
        TaskGroupContext context = installTestContext(taskExecutionService, groupLocation);

        try {
            ScheduledFuture<?> first =
                    taskExecutionService.registerTimerFlushTask(taskLocation, () -> {}, 1_000L);
            ScheduledFuture<?> second =
                    taskExecutionService.registerTimerFlushTask(taskLocation, () -> {}, 2_000L);

            Assertions.assertNotSame(first, second);
            Assertions.assertTrue(
                    first.isCancelled(), "previous future must be cancelled on re-register");
            Assertions.assertFalse(second.isCancelled(), "new future must remain active");

            taskExecutionService.closeTimerFlushTask(taskLocation);
        } finally {
            removeTestContext(taskExecutionService, groupLocation, context);
        }
    }

    @Test
    public void testCloseTimerFlushOnUnknownLocationIsNoop() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation groupLocation = new TaskGroupLocation(jobId, pipeLineId, 203L);
        TaskLocation unknown = new TaskLocation(groupLocation, 1L, 99);

        Assertions.assertDoesNotThrow(() -> taskExecutionService.closeTimerFlushTask(unknown));
    }

    private static TaskGroupContext installTestContext(
            TaskExecutionService taskExecutionService, TaskGroupLocation location) {
        TaskGroup taskGroup =
                new TaskGroupDefaultImpl(location, "timer-test", Collections.emptyList());
        TaskGroupContext context =
                new TaskGroupContext(
                        FLAKE_ID_GENERATOR.newId(),
                        taskGroup,
                        new ConcurrentHashMap<>(),
                        new ConcurrentHashMap<>());
        ConcurrentMap<TaskGroupLocation, TaskGroupContext> executionContexts =
                getField(taskExecutionService, "executionContexts");
        ConcurrentMap<TaskGroupContext, ConcurrentMap<TaskLocation, ScheduledFuture<?>>>
                timerFlushFutures = getField(taskExecutionService, "timerFlushFutures");
        timerFlushFutures.put(context, new ConcurrentHashMap<>());
        executionContexts.put(location, context);
        return context;
    }

    private static void removeTestContext(
            TaskExecutionService taskExecutionService,
            TaskGroupLocation location,
            TaskGroupContext context) {
        ConcurrentMap<TaskGroupLocation, TaskGroupContext> executionContexts =
                getField(taskExecutionService, "executionContexts");
        ConcurrentMap<TaskGroupContext, ConcurrentMap<TaskLocation, ScheduledFuture<?>>>
                timerFlushFutures = getField(taskExecutionService, "timerFlushFutures");
        executionContexts.remove(location, context);
        timerFlushFutures.remove(context);
    }

    private static class ContextInitializationFailureTask implements Task {

        @Override
        public void setTaskExecutionContext(TaskExecutionContext taskExecutionContext) {
            throw new IllegalStateException("context initialization failed");
        }

        @Override
        public ProgressState call() {
            return ProgressState.DONE;
        }

        @Override
        public Long getTaskID() {
            return 1L;
        }
    }

    @Test
    void sameLocationWithAnotherAllocationCannotAcknowledgeAnUnstartedExecution() throws Exception {
        var tasks = server.getTaskExecutionService();
        var resources = server.getCoordinatorService().getResourceManager();
        var location = newTaskGroupLocation();
        long jobId = location.getJobId();
        var a = resources.applyResource(jobId, new ResourceProfile(), null).get();
        var b = resources.applyResource(jobId, new ResourceProfile(), null).get();
        var payload =
                nodeEngine
                        .getSerializationService()
                        .toData(new TestTask(new AtomicBoolean(), 100, true));
        try {
            for (long id : new long[] {11, 11, 12}) {
                var info =
                        new TaskGroupImmutableInformation(
                                jobId,
                                id,
                                TaskGroupType.INTERMEDIATE_BLOCKING_QUEUE,
                                location,
                                "same-location",
                                List.of(payload),
                                List.of(emptySet()),
                                List.of(emptySet()));
                var result = tasks.deployAllocated(info, (id == 11 ? a : b).getSequence());
                assertEquals(11L, tasks.getActiveExecutionContext(location).getExecutionId());
                assertEquals(id == 11, result.isSuccess(), "Deployment result for execution " + id);
            }
        } finally {
            tasks.cancelTaskGroup(location);
            resources.releaseResources(jobId, List.of(a, b)).join();
        }
    }
}
