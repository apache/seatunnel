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

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.api.common.metrics.Measurement;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.QueueType;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.PlanUtils;
import org.apache.seatunnel.engine.server.exception.JobProcessBusyException;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGateway;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.TestTask;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.task.AbstractTask;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.checkpoint.BarrierFlowOperation;
import org.apache.seatunnel.engine.server.task.operation.source.LastCheckpointNotifyOperation;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.io.IOException;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Collections.emptySet;
import static org.apache.seatunnel.api.common.metrics.MetricNames.SINK_WRITE_COUNT;
import static org.apache.seatunnel.api.common.metrics.MetricNames.SOURCE_RECEIVED_COUNT;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Deterministic regressions for per-job worker JVM lifecycle, checkpoint callback retention,
 * attempt-guarded status updates, non-blocking startup, IPC backpressure, and final worker metrics.
 */
class JobProcessLifecycleRegressionTest extends AbstractSeaTunnelServerTest {

    @Override
    public SeaTunnelConfig loadSeaTunnelConfig() {
        SeaTunnelConfig config = super.loadSeaTunnelConfig();
        // Long backup interval ensures batch jobs finish well before any periodic report tick.
        config.getEngineConfig().setJobMetricsBackupInterval(60);
        return config;
    }

    /** Blocking writer task whose fallback close() pauses on a cross-process counter barrier. */
    public static final class BarrierCloseTask extends TestTask {
        private final long taskId;
        private final String logPath;
        private transient TaskExecutionContext context;

        public BarrierCloseTask(long taskId, Path logPath) {
            super(new AtomicBoolean(false), 50, false);
            this.taskId = taskId;
            this.logPath = logPath.toString();
        }

        @Override
        public Long getTaskID() {
            return taskId;
        }

        @Override
        public void setTaskExecutionContext(TaskExecutionContext context) {
            this.context = context;
        }

        @Override
        public void close() throws IOException {
            // Signal parent that close() started and block until parent releases the barrier.
            context.errorCounters().addAndGet("close-entered", ProcessHandle.current().pid());
            Files.writeString(
                    Path.of(logPath),
                    "old-close-committed\n",
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        }
    }

    /** Simple blocking task that reports its child PID once initialized and runs until canceled. */
    public static final class PidReportingTask extends TestTask {
        private final long taskId;
        private final String counterKey;

        public PidReportingTask(long taskId, String counterKey) {
            super(new AtomicBoolean(false), 50, false);
            this.taskId = taskId;
            this.counterKey = counterKey;
        }

        @Override
        public Long getTaskID() {
            return taskId;
        }

        @Override
        public void setTaskExecutionContext(TaskExecutionContext context) {
            context.errorCounters().addAndGet(counterKey, ProcessHandle.current().pid());
        }
    }

    /** Task that completes cleanly (FINISHED) and records late notifyCheckpointComplete calls. */
    public static final class IdleFinishingTask extends TestTask {
        private final long taskId;
        private transient TaskExecutionContext context;

        public IdleFinishingTask(long taskId) {
            super(new AtomicBoolean(true), 0, false);
            this.taskId = taskId;
        }

        @Override
        public Long getTaskID() {
            return taskId;
        }

        @Override
        public void setTaskExecutionContext(TaskExecutionContext context) {
            this.context = context;
        }

        @Override
        public ProgressState call() {
            return ProgressState.DONE;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            context.errorCounters().addAndGet("cp-" + checkpointId, 1L);
        }
    }

    @Test
    void preAllocationSharesOneStartupAndSurvivesStaleRelease() {
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(2);
        config.setJobProcessMaxConcurrentStarts(1);
        config.setJobProcessMaxSlots(2);
        try (JobProcessManager manager =
                new JobProcessManager(
                        server.getTaskExecutionService(),
                        config,
                        Mockito.mock(EngineStateStores.class),
                        CompletableFuture.EXECUTOR,
                        null)) {
            assertTrue(manager.reserve(1, "first"));
            WorkerProfile profile = server.getSlotService().getWorkerProfile();
            manager.describe(profile);
            WorkerProfile remote =
                    nodeEngine
                            .getSerializationService()
                            .toObject(nodeEngine.getSerializationService().toData(profile));
            assertTrue(remote.accepts(1));
            assertFalse(remote.accepts(2));
            assertEquals(profile.getAttributes(), remote.getAttributes());
            assertTrue(manager.reserve(1, "second"));
            assertFalse(manager.reserve(1, "third"));
            manager.releaseSlot(1, "first");
            manager.releaseSlot(1, "first");
            assertFalse(manager.reserve(2, "another"));
            manager.releaseSlot(1, "second");
            assertTrue(manager.reserve(2, "another"));
        }
    }

    @Test
    void concurrentJobsCannotBothClaimTheLastProcess() throws Exception {
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        try (JobProcessManager manager =
                new JobProcessManager(
                        server.getTaskExecutionService(),
                        config,
                        Mockito.mock(EngineStateStores.class),
                        CompletableFuture.EXECUTOR,
                        null)) {
            CompletableFuture<Void> start = new CompletableFuture<>();
            Future<Boolean> first = start.thenApplyAsync(ignored -> manager.reserve(1, "first"));
            Future<Boolean> second = start.thenApplyAsync(ignored -> manager.reserve(2, "second"));
            start.complete(null);
            boolean granted = first.get(10, TimeUnit.SECONDS);
            assertNotEquals(granted, second.get(10, TimeUnit.SECONDS).booleanValue());
            manager.releaseSlot(granted ? 1 : 2, granted ? "first" : "second");
            assertTrue(manager.reserve(3, "after-rollback"));
        }
    }

    @Test
    void pressureRecoversOnlyAfterHealthySamplesAndPendingMemoryIsCharged() {
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(8);
        config.setJobProcessTotalCpuMillis(2000);
        config.setJobProcessTotalMemoryMb(3072);
        config.setJobProcessMemoryMb(1024);
        config.setJobProcessCpuMillis(1000);
        assertEquals(2, WorkerLoadProtection.capacity(config));
        config.setJobProcessTotalMemoryMb(1023);
        assertThrows(IllegalArgumentException.class, () -> WorkerLoadProtection.capacity(config));
        config.setJobProcessTotalMemoryMb(3072);
        config.setWorkerLoadEnabled(true);
        WorkerLoadProtection gate = new WorkerLoadProtection(config);
        assertNotNull(gate.busy());
        long available = 1536L * 1024 * 1024;
        for (int i = 0; i < 3; i++) {
            gate.update(.9, .2, .4, .5, false, available, Map.of());
        }
        assertEquals("CPU load", gate.busy());
        for (int i = 0; i < 5; i++) {
            gate.update(.2, .2, .4, .5, false, available, Map.of());
        }
        assertNotNull(gate.busy());
        gate.update(.2, .2, .4, .5, false, available, Map.of());
        assertNull(gate.busy());
        assertEquals(1L, gate.remaining(0, 0, 0));
        assertEquals(0L, gate.remaining(1, 1, 0));
        assertEquals(1L, gate.remaining(1, 0, 512L * 1024 * 1024));
        gate.update(.2, .2, .95, .5, false, available, Map.of());
        assertEquals("system memory", gate.busy());
        assertTrue(gate.remaining(1, 0, available) < 0);
    }

    /**
     * R1: A non-last blocking task group must complete fallback close() before reporting terminal
     * status while a sibling keeps the child JVM alive, preventing an old close-side commit from
     * racing with a replacement attempt.
     */
    @Test
    @Timeout(30)
    void nonLastGroupFinishesCloseBeforeReportingTerminalStatus(@TempDir Path temp)
            throws Exception {
        Path sinkLog = temp.resolve("sink-commits.log");
        long jobId = 71001L;
        TaskGroupLocation g1 = new TaskGroupLocation(jobId, 1, 1L);
        TaskGroupLocation g2 = new TaskGroupLocation(jobId, 1, 2L);

        TaskExecutionService owner = Mockito.mock(TaskExecutionService.class);
        Mockito.when(owner.getNodeEngine())
                .thenReturn(server.getTaskExecutionService().getNodeEngine());
        List<TaskExecutionState> reported = new CopyOnWriteArrayList<>();
        Mockito.doAnswer(
                        call -> {
                            reported.add(call.getArgument(1));
                            return null;
                        })
                .when(owner)
                .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());

        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        CountDownLatch closeEntered = new CountDownLatch(1);
        CountDownLatch allowCloseToFinish = new CountDownLatch(1);
        CompletableFuture<Long> siblingPid = new CompletableFuture<>();
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(Mockito.eq("sibling"), Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            siblingPid.complete(call.getArgument(1));
                            return 1L;
                        });
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(Mockito.eq("close-entered"), Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            closeEntered.countDown();
                            assertTrue(allowCloseToFinish.await(15, TimeUnit.SECONDS));
                            return 1L;
                        });

        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        config.setTaskExecutionThreadShareMode(ThreadShareMode.OFF);

        try (JobProcessManager manager =
                new JobProcessManager(owner, config, stores, CompletableFuture.EXECUTOR, null)) {
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            jobId, 101L, g2, new PidReportingTask(2L, "sibling")))
                            .isSuccess());
            long childPid = siblingPid.get(15, TimeUnit.SECONDS);
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            jobId, 102L, g1, new BarrierCloseTask(1L, sinkLog)))
                            .isSuccess());

            // Cancel non-last group g1 while sibling g2 keeps the same child JVM alive.
            manager.cancel(g1);
            assertTrue(closeEntered.await(15, TimeUnit.SECONDS));

            // While g1's close() is paused, terminal status MUST NOT be reported to the master.
            TimeUnit.MILLISECONDS.sleep(300);
            assertTrue(
                    reported.isEmpty(),
                    "Terminal status reported before non-last task group close() finished");
            assertFalse(Files.exists(sinkLog));

            // Release close() -> old commit finishes first, then terminal CANCELED is reported.
            allowCloseToFinish.countDown();
            await().atMost(15, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    reported.stream()
                                            .anyMatch(s -> g1.equals(s.getTaskGroupLocation())));

            assertTrue(Files.exists(sinkLog));
            assertEquals("old-close-committed\n", Files.readString(sinkLog));
            // Sibling g2 is still running in the exact same child JVM.
            assertTrue(manager.active(g2));
            assertTrue(ProcessHandle.of(childPid).map(ProcessHandle::isAlive).orElse(false));
        } finally {
            allowCloseToFinish.countDown();
        }
    }

    /**
     * F1: When an idle reader group finishes alone on a worker, its finished context and child JVM
     * stay reachable for later checkpoint completion callbacks and takeover replay until explicit
     * clean() retires the retained group and frees worker capacity.
     */
    @Test
    @Timeout(30)
    void finishedIdleGroupRemainsReachableForLateCheckpointsUntilClean() throws Exception {
        long jobId = 72001L;
        long taskId = 11L;
        TaskGroupLocation group = new TaskGroupLocation(jobId, 1, 1L);
        TaskLocation taskLoc = new TaskLocation(group, taskId, 0);

        TaskExecutionService owner = Mockito.mock(TaskExecutionService.class);
        Mockito.when(owner.getNodeEngine())
                .thenReturn(server.getTaskExecutionService().getNodeEngine());
        CompletableFuture<TaskExecutionState> terminal = new CompletableFuture<>();
        Mockito.doAnswer(
                        call -> {
                            terminal.complete(call.getArgument(1));
                            return null;
                        })
                .when(owner)
                .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());

        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        List<String> checkpointCallbacks = new CopyOnWriteArrayList<>();
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(Mockito.anyString(), Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            checkpointCallbacks.add(call.getArgument(0));
                            return 1L;
                        });

        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        config.setTaskExecutionThreadShareMode(ThreadShareMode.OFF);

        try (JobProcessManager manager =
                new JobProcessManager(owner, config, stores, CompletableFuture.EXECUTOR, null)) {
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            jobId,
                                            201L,
                                            group,
                                            new IdleFinishingTask(taskLoc.getTaskID())))
                            .isSuccess());

            TaskExecutionState finished = terminal.get(15, TimeUnit.SECONDS);
            assertEquals(ExecutionState.FINISHED, finished.getExecutionState());
            assertEquals(Long.valueOf(201L), finished.getExecutionId());
            // Active probe matches thread mode (false after FINISHED), while capacity is retained.
            assertFalse(manager.active(group));

            TaskGroupLocation otherJob = new TaskGroupLocation(jobId + 1, 1, 1L);
            TaskDeployState overCapacity =
                    manager.deploy(
                            singleTaskInfo(jobId + 1, 202L, otherJob, new IdleFinishingTask(12L)));
            assertFalse(overCapacity.isSuccess());
            assertTrue(overCapacity.getThrowableMsg().contains("job-process-limit"));

            // Simulate closing checkpoint N replay + two subsequent checkpoints N+1 and N+2.
            for (long cpId : new long[] {10L, 11L, 12L}) {
                manager.invoke(taskLoc, new CheckpointFinishedOperation(taskLoc, cpId, true));
            }
            assertEquals(List.of("cp-10", "cp-11", "cp-12"), checkpointCallbacks);

            // Explicit CleanTaskGroupContextOperation retires the retained child and frees
            // capacity.
            manager.clean(group);
            await().atMost(15, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                TaskDeployState next =
                                        manager.deploy(
                                                singleTaskInfo(
                                                        jobId + 2,
                                                        203L,
                                                        new TaskGroupLocation(jobId + 2, 1, 1L),
                                                        new IdleFinishingTask(13L)));
                                if (next.isSuccess()) {
                                    manager.clean(new TaskGroupLocation(jobId + 2, 1, 1L));
                                    return true;
                                }
                                return false;
                            });
        }
    }

    /**
     * F2 (Worker + Master): (a) When a child dies during an in-flight deploy alongside an accepted
     * sibling, only the sibling receives an async FAILED report (carrying its executionId); (b) a
     * delayed FAILED report for an obsolete executionId arriving at JobMaster after a replacement
     * vertex is running leaves the replacement state, error, and slot untouched, while master
     * reattachment (unknown executionId) still accepts live task reports.
     */
    @Test
    @Timeout(30)
    void delayedOldChildFailureDoesNotAffectReplacementVertexOrReleaseItsSlot() throws Exception {
        // Part A: Worker single terminal path for deploying group + async FAILED for sibling.
        long jobId = 73001L;
        TaskGroupLocation siblingLoc = new TaskGroupLocation(jobId, 1, 1L);
        TaskGroupLocation deployingLoc = new TaskGroupLocation(jobId, 1, 2L);

        TaskExecutionService owner = Mockito.mock(TaskExecutionService.class);
        Mockito.when(owner.getNodeEngine())
                .thenReturn(server.getTaskExecutionService().getNodeEngine());
        List<TaskExecutionState> workerReports = new CopyOnWriteArrayList<>();
        Mockito.doAnswer(
                        call -> {
                            workerReports.add(call.getArgument(1));
                            return null;
                        })
                .when(owner)
                .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());

        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        CompletableFuture<Long> childPidFuture = new CompletableFuture<>();
        CountDownLatch heldInDeploy = new CountDownLatch(1);
        CountDownLatch releaseDeploy = new CountDownLatch(1);
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(Mockito.eq("sibling-ready"), Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            childPidFuture.complete(call.getArgument(1));
                            return 1L;
                        });
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(Mockito.eq("hold-deploy"), Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            heldInDeploy.countDown();
                            assertTrue(releaseDeploy.await(15, TimeUnit.SECONDS));
                            return 1L;
                        });

        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        config.setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
        BlockingQueue<Runnable> callbacks = new LinkedBlockingQueue<>();
        try (JobProcessManager manager =
                new JobProcessManager(owner, config, stores, callbacks::add, null)) {
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            jobId,
                                            301L,
                                            siblingLoc,
                                            new PidReportingTask(1L, "sibling-ready")))
                            .isSuccess());
            ProcessHandle child =
                    ProcessHandle.of(childPidFuture.get(15, TimeUnit.SECONDS)).orElseThrow();

            Future<TaskDeployState> secondDeploy =
                    CompletableFuture.supplyAsync(
                            () ->
                                    manager.deploy(
                                            singleTaskInfo(
                                                    jobId,
                                                    302L,
                                                    deployingLoc,
                                                    new PidReportingTask(2L, "hold-deploy"))));
            assertTrue(heldInDeploy.await(15, TimeUnit.SECONDS));
            assertTrue(child.destroyForcibly());
            assertFalse(secondDeploy.get(15, TimeUnit.SECONDS).isSuccess());

            // Drain exited() and its queued lost-group callback(s).
            Runnable exitCb = callbacks.poll(10, TimeUnit.SECONDS);
            assertNotNull(exitCb);
            exitCb.run();
            Runnable siblingCb = callbacks.poll(10, TimeUnit.SECONDS);
            assertNotNull(siblingCb);
            siblingCb.run();
            // No extra callback should have been queued for deployingLoc.
            assertEquals(null, callbacks.poll(200, TimeUnit.MILLISECONDS));

            assertEquals(1, workerReports.size());
            assertEquals(siblingLoc, workerReports.get(0).getTaskGroupLocation());
            assertEquals(ExecutionState.FAILED, workerReports.get(0).getExecutionState());
            assertEquals(Long.valueOf(301L), workerReports.get(0).getExecutionId());
        } finally {
            releaseDeploy.countDown();
        }

        // Part B: Master-side attempt guard against delayed FAILED after replacement is running.
        long masterJobId =
                instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("delayed-failure-guard");
        JobContext jobContext = new JobContext(masterJobId);
        jobContext.setJobMode(JobMode.BATCH);
        jobConfig.setJobContext(jobContext);
        LogicalDag logicalDag =
                TestUtils.createTestLogicalPlan(
                        "batch_fake_to_console.conf",
                        "delayed-failure-guard-" + masterJobId,
                        masterJobId);
        JobImmutableInformation jobInfo =
                new JobImmutableInformation(
                        masterJobId,
                        "delayed-failure-guard",
                        nodeEngine.getSerializationService(),
                        logicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());
        IMap<Object, Object> stateIMap =
                nodeEngine.getHazelcastInstance().getMap("test-f2-state-" + masterJobId);
        IMap<Object, Long[]> timestampsIMap =
                nodeEngine.getHazelcastInstance().getMap("test-f2-ts-" + masterJobId);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> slotsIMap =
                nodeEngine.getHazelcastInstance().getMap("test-f2-slots-" + masterJobId);
        IMap<Long, JobInfo> runningInfoIMap =
                nodeEngine.getHazelcastInstance().getMap("test-f2-info-" + masterJobId);

        ResourceManager resourceManager = Mockito.mock(ResourceManager.class);
        Mockito.when(resourceManager.releaseResources(Mockito.anyLong(), Mockito.anyList()))
                .thenReturn(CompletableFuture.completedFuture(null));
        JobHistoryService historyService = Mockito.mock(JobHistoryService.class);
        var executor = Executors.newSingleThreadExecutor();
        try {
            JobMaster jobMaster =
                    new JobMaster(
                            masterJobId,
                            nodeEngine.getSerializationService().toData(jobInfo),
                            nodeEngine,
                            executor,
                            resourceManager,
                            historyService,
                            stateIMap,
                            timestampsIMap,
                            slotsIMap,
                            runningInfoIMap,
                            server.getSeaTunnelConfig().getEngineConfig(),
                            server);
            PhysicalPlan plan =
                    PlanUtils.fromLogicalDAG(
                                    logicalDag,
                                    nodeEngine,
                                    jobInfo,
                                    System.currentTimeMillis(),
                                    executor,
                                    server.getClassLoaderService(),
                                    instance.getFlakeIdGenerator(
                                            Constant.SEATUNNEL_ID_GENERATOR_NAME),
                                    stateIMap,
                                    timestampsIMap,
                                    QueueType.BLOCKINGQUEUE,
                                    server.getSeaTunnelConfig().getEngineConfig())
                            .f0();
            ReflectionUtils.setField(
                    jobMaster, JobMaster.class, "jobImmutableInformation", jobInfo);
            ReflectionUtils.setField(jobMaster, JobMaster.class, "physicalPlan", plan);
            plan.setJobMaster(jobMaster);

            PhysicalVertex vertex = plan.getPipelineList().get(0).getPhysicalVertexList().get(0);
            PipelineLocation pipelineLoc = plan.getPipelineList().get(0).getPipelineLocation();
            TaskGroupLocation loc = vertex.getTaskGroupLocation();
            SlotProfile slot1 = new SlotProfile(nodeEngine.getThisAddress(), 1, null, "worker-1");
            SlotProfile slot2 = new SlotProfile(nodeEngine.getThisAddress(), 2, null, "worker-2");

            // Attempt 1 deploys (recording its real executionId in deployInternal), fails, and
            // is reset.
            slotsIMap.put(pipelineLoc, new HashMap<>(Map.of(loc, slot1)));
            vertex.initStateFuture();
            vertex.startPhysicalVertex();
            vertex.updateTaskState(ExecutionState.DEPLOYING);
            Long attempt1ExecutionId =
                    (Long)
                            ReflectionUtils.getField(
                                            vertex, PhysicalVertex.class, "currentExecutionId")
                                    .orElseThrow();
            assertNotNull(attempt1ExecutionId);
            if (!vertex.getExecutionState().isEndState()) {
                vertex.updateTaskState(ExecutionState.FAILED);
            }
            vertex.stopPhysicalVertex();
            vertex.reset();

            // Delayed failure arriving between reset() and replacement deploy is ignored.
            jobMaster.updateTaskExecutionState(
                    new TaskExecutionState(
                            loc, ExecutionState.FAILED, "stale-attempt-1", attempt1ExecutionId));
            assertEquals(ExecutionState.CREATED, vertex.getExecutionState());
            Mockito.verify(resourceManager, Mockito.never())
                    .releaseResources(Mockito.anyLong(), Mockito.anyList());

            // Replacement attempt 2 is deployed and RUNNING on slot2 with a distinct executionId.
            var deploy =
                    PhysicalVertex.class.getDeclaredMethod(
                            "deployInternal", java.util.function.Function.class);
            deploy.setAccessible(true);
            slotsIMap.put(pipelineLoc, new HashMap<>(Map.of(loc, slot2)));
            vertex.initStateFuture();
            vertex.updateTaskState(ExecutionState.DEPLOYING);
            deploy.invoke(
                    vertex,
                    (java.util.function.Function<TaskGroupImmutableInformation, TaskDeployState>)
                            ignored -> TaskDeployState.success());
            long attempt2ExecutionId =
                    (Long)
                            ReflectionUtils.getField(
                                            vertex, PhysicalVertex.class, "currentExecutionId")
                                    .orElseThrow();
            assertNotEquals(attempt1ExecutionId.longValue(), attempt2ExecutionId);

            // Held stale FAILED for attempt 1 arrives while replacement attempt 2 is RUNNING: must
            // be ignored and slot2 must NOT be released.
            jobMaster.updateTaskExecutionState(
                    new TaskExecutionState(
                            loc, ExecutionState.FAILED, "stale-attempt-1", attempt1ExecutionId));
            assertEquals(ExecutionState.RUNNING, vertex.getExecutionState());
            Mockito.verify(resourceManager, Mockito.never())
                    .releaseResources(Mockito.anyLong(), Mockito.anyList());

            // Rebuild the master plan from the same distributed maps. The replacement's
            // execution identity must survive losing all in-memory state in the old vertex.
            PhysicalPlan restored =
                    PlanUtils.fromLogicalDAG(
                                    logicalDag,
                                    nodeEngine,
                                    jobInfo,
                                    System.currentTimeMillis(),
                                    executor,
                                    server.getClassLoaderService(),
                                    instance.getFlakeIdGenerator(
                                            Constant.SEATUNNEL_ID_GENERATOR_NAME),
                                    stateIMap,
                                    timestampsIMap,
                                    QueueType.BLOCKINGQUEUE,
                                    server.getSeaTunnelConfig().getEngineConfig())
                            .f0();
            restored.setJobMaster(jobMaster);
            ReflectionUtils.setField(jobMaster, JobMaster.class, "physicalPlan", restored);
            vertex = restored.getPipelineList().get(0).getPhysicalVertexList().get(0);
            assertEquals(loc, vertex.getTaskGroupLocation());
            assertEquals(ExecutionState.RUNNING, vertex.getExecutionState());
            jobMaster.updateTaskExecutionState(
                    new TaskExecutionState(
                            loc,
                            ExecutionState.FAILED,
                            "stale-after-restore",
                            attempt1ExecutionId));
            assertEquals(ExecutionState.RUNNING, vertex.getExecutionState());
            Mockito.verify(resourceManager, Mockito.never())
                    .releaseResources(Mockito.anyLong(), Mockito.anyList());

            // Real terminal report for current attempt 2 IS accepted and releases slot2.
            jobMaster.updateTaskExecutionState(
                    new TaskExecutionState(loc, ExecutionState.FINISHED, attempt2ExecutionId));
            assertEquals(ExecutionState.FINISHED, vertex.getExecutionState());
            Mockito.verify(resourceManager, Mockito.times(1))
                    .releaseResources(Mockito.eq(masterJobId), Mockito.eq(List.of(slot2)));

            // Legacy reattachment (no persisted execution ID) still accepts live
            // task reports carrying a non-null executionId.
            PhysicalVertex reattached =
                    plan.getPipelineList().get(0).getCoordinatorVertexList().get(0);
            reattached.initStateFuture();
            reattached.startPhysicalVertex();
            reattached.updateTaskState(ExecutionState.RUNNING);
            assertTrue(
                    reattached.updateStateByExecutionService(
                            new TaskExecutionState(
                                    reattached.getTaskGroupLocation(),
                                    ExecutionState.FINISHED,
                                    9999L)));
            assertEquals(ExecutionState.FINISHED, reattached.getExecutionState());
        } finally {
            executor.shutdownNow();
            stateIMap.destroy();
            timestampsIMap.destroy();
            slotsIMap.destroy();
            runningInfoIMap.destroy();
        }
    }

    /**
     * F3: Holding job B's launcher longer than job A's lease must not block job A's lease renewals
     * or restart A, and canceling B during the hold must leak neither a child process nor capacity.
     */
    @Test
    @Timeout(30)
    void slowLaunchOfJobBDoesNotStallJobALeaseAndCancelDuringHoldLeaksNothing() throws Exception {
        long jobA = 74001L;
        long jobB = 74002L;
        long jobC = 74003L;
        TaskGroupLocation groupA = new TaskGroupLocation(jobA, 1, 1L);
        TaskGroupLocation groupB = new TaskGroupLocation(jobB, 1, 1L);
        TaskGroupLocation groupC = new TaskGroupLocation(jobC, 1, 1L);

        TaskExecutionService owner = Mockito.mock(TaskExecutionService.class);
        Mockito.when(owner.getNodeEngine())
                .thenReturn(server.getTaskExecutionService().getNodeEngine());
        List<TaskExecutionState> reports = new CopyOnWriteArrayList<>();
        Mockito.doAnswer(
                        call -> {
                            reports.add(call.getArgument(1));
                            return null;
                        })
                .when(owner)
                .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());

        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        CompletableFuture<Long> pidA = new CompletableFuture<>();
        CompletableFuture<Long> pidC = new CompletableFuture<>();
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(Mockito.eq("jobA"), Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            pidA.complete(call.getArgument(1));
                            return 1L;
                        });
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(Mockito.eq("jobC"), Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            pidC.complete(call.getArgument(1));
                            return 1L;
                        });

        CountDownLatch jobBLaunchEntered = new CountDownLatch(1);
        CountDownLatch releaseJobBLaunch = new CountDownLatch(1);
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(2);
        config.setTaskExecutionThreadShareMode(ThreadShareMode.OFF);

        try (JobProcessManager manager =
                new JobProcessManager(
                        owner,
                        config,
                        stores,
                        CompletableFuture.EXECUTOR,
                        null,
                        launchingJobId -> {
                            if (launchingJobId == jobB) {
                                jobBLaunchEntered.countDown();
                                try {
                                    assertTrue(releaseJobBLaunch.await(20, TimeUnit.SECONDS));
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new IOException("interrupted", e);
                                }
                            }
                        })) {
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            jobA, 401L, groupA, new PidReportingTask(1L, "jobA")))
                            .isSuccess());
            long childAPid = pidA.get(15, TimeUnit.SECONDS);
            ProcessHandle handleA = ProcessHandle.of(childAPid).orElseThrow();

            Future<TaskDeployState> deployB =
                    CompletableFuture.supplyAsync(
                            () ->
                                    manager.deploy(
                                            singleTaskInfo(
                                                    jobB,
                                                    402L,
                                                    groupB,
                                                    new PidReportingTask(2L, "jobB"))));
            assertTrue(jobBLaunchEntered.await(15, TimeUnit.SECONDS));
            assertTrue(manager.active(groupB));

            // While B is blocked in launch, capacity is already reserved (job C is rejected), AND
            // manager lock is NOT held so job A continues renewing its lease for > 5s without exit.
            TaskDeployState rejectedWhileBStarting =
                    manager.deploy(
                            singleTaskInfo(jobC, 403L, groupC, new PidReportingTask(3L, "jobC")));
            assertFalse(rejectedWhileBStarting.isSuccess());
            assertTrue(rejectedWhileBStarting.getThrowableMsg().contains("job-process-limit"));

            // Hold B past the 5-second max child lease window; A must keep its exact PID alive.
            TimeUnit.MILLISECONDS.sleep(5500);
            assertTrue(handleA.isAlive(), "Job A died while job B was launching");
            assertTrue(manager.active(groupA));

            // Cancel B during the hold, then release B's launcher: no leaked child or reservation.
            manager.cancel(groupB);
            releaseJobBLaunch.countDown();
            assertTrue(deployB.get(15, TimeUnit.SECONDS).isSuccess());
            await().atMost(15, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    !manager.active(groupB)
                                            && reports.stream()
                                                    .anyMatch(
                                                            s ->
                                                                    groupB.equals(
                                                                                    s
                                                                                            .getTaskGroupLocation())
                                                                            && s.getExecutionState()
                                                                                    == ExecutionState
                                                                                            .CANCELED));

            // B's slot was freed: job C can now launch cleanly while job A still keeps its PID.
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            jobC, 404L, groupC, new PidReportingTask(4L, "jobC")))
                            .isSuccess());
            long childCPid = pidC.get(15, TimeUnit.SECONDS);
            assertNotEquals(childAPid, childCPid);
            assertTrue(handleA.isAlive());
        } finally {
            releaseJobBLaunch.countDown();
        }
    }

    /**
     * F5: (a) Two enumerators each send 33 barriers over the same 32-thread channel while unrelated
     * calls can still run. (b) Under worker-side pool saturation, LastCheckpointNotifyOperation
     * retries pre-dispatch busy rejections up to a bound and fails the task explicitly if
     * saturation persists, never stranding in PREPARE_CLOSE.
     */
    @Test
    @Timeout(30)
    void enumeratorBoundsBarrierFanoutAndNeverStrandsLastCheckpointNotify() throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) nodeEngine.getSerializationService();
        Address remote = new Address("127.0.0.1", 5801);

        // Part A: 33 readers over a real JobProcessChannel (max 32 handlers) with first 16 held.
        AtomicInteger activeBarriers = new AtomicInteger();
        AtomicInteger maxActiveBarriers = new AtomicInteger();
        AtomicInteger deliveredBarriers = new AtomicInteger();
        CountDownLatch windowFilled = new CountDownLatch(16);
        CountDownLatch releaseBarriers = new CountDownLatch(1);
        try (PipedInputStream c2wIn = new PipedInputStream(1024 * 1024);
                PipedOutputStream c2wOut = new PipedOutputStream(c2wIn);
                PipedInputStream w2cIn = new PipedInputStream(1024 * 1024);
                PipedOutputStream w2cOut = new PipedOutputStream(w2cIn);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, c2wIn, w2cOut, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, w2cIn, c2wOut, e -> {})) {
            worker.start(
                    (command, data) -> {
                        if ("member".equals(command)) {
                            Operation op = data.readObject();
                            data.readObject(); // member address
                            if (op instanceof BarrierFlowOperation) {
                                int current = activeBarriers.incrementAndGet();
                                maxActiveBarriers.accumulateAndGet(current, Math::max);
                                windowFilled.countDown();
                                try {
                                    assertTrue(releaseBarriers.await(15, TimeUnit.SECONDS));
                                } finally {
                                    activeBarriers.decrementAndGet();
                                }
                                deliveredBarriers.incrementAndGet();
                                return null;
                            }
                        }
                        return null;
                    });
            child.start((command, data) -> null);

            TaskGateway gateway =
                    new TaskGateway() {
                        @Override
                        public <E> CompletableFuture<E> sendToMaster(Operation op) {
                            return child.request("master", op);
                        }

                        @Override
                        public <E> CompletableFuture<E> sendToMember(
                                Operation op, Address address) {
                            return child.request("member", op, address);
                        }
                    };
            TaskExecutionService childService = Mockito.mock(TaskExecutionService.class);
            Mockito.when(childService.getWorkerGateway()).thenReturn(gateway);

            SourceSplitEnumeratorTask<?> enumerator =
                    new SourceSplitEnumeratorTask<>(
                            75001L,
                            new TaskLocation(new TaskGroupLocation(75001L, 1, 1L), 1L, 0),
                            null);
            enumerator.setTaskExecutionContext(
                    new TaskExecutionContext(enumerator, null, null, childService));
            Map<TaskLocation, Address> readers = new LinkedHashMap<>();
            for (int i = 0; i < 33; i++) {
                readers.put(
                        new TaskLocation(new TaskGroupLocation(75001L, 1, 100L + i), 100L + i, i),
                        remote);
            }
            ReflectionUtils.setField(
                    enumerator, SourceSplitEnumeratorTask.class, "taskMemberMapping", readers);

            CheckpointBarrier barrier =
                    new CheckpointBarrier(
                            1L,
                            System.currentTimeMillis(),
                            CheckpointType.CHECKPOINT_TYPE,
                            new HashSet<>(),
                            new HashSet<>());
            var sendMethod =
                    SourceSplitEnumeratorTask.class.getDeclaredMethod(
                            "sendToActiveReader",
                            org.apache.seatunnel.engine.server.task.record.Barrier.class);
            sendMethod.setAccessible(true);

            Future<?> fanout =
                    CompletableFuture.runAsync(
                            () -> {
                                try {
                                    sendMethod.invoke(enumerator, barrier);
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            });
            assertTrue(windowFilled.await(10, TimeUnit.SECONDS));
            SourceSplitEnumeratorTask<?> sibling =
                    new SourceSplitEnumeratorTask<>(
                            75001L,
                            new TaskLocation(new TaskGroupLocation(75001L, 2, 1L), 1L, 0),
                            null);
            sibling.setTaskExecutionContext(
                    new TaskExecutionContext(sibling, null, null, childService));
            ReflectionUtils.setField(
                    sibling, SourceSplitEnumeratorTask.class, "taskMemberMapping", readers);
            CountDownLatch started = new CountDownLatch(1);
            Future<?> second =
                    CompletableFuture.runAsync(
                            () -> {
                                started.countDown();
                                try {
                                    sendMethod.invoke(sibling, barrier);
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            });
            assertTrue(started.await(5, TimeUnit.SECONDS));
            TimeUnit.MILLISECONDS.sleep(200);
            // Both enumerators share one channel. Unrelated RPCs must still make progress.
            child.request("probe").get(5, TimeUnit.SECONDS);
            assertEquals(16, maxActiveBarriers.get());
            releaseBarriers.countDown();
            fanout.get(15, TimeUnit.SECONDS);
            second.get(15, TimeUnit.SECONDS);
            assertEquals(66, deliveredBarriers.get());
            assertTrue(maxActiveBarriers.get() <= 16);
        } finally {
            releaseBarriers.countDown();
        }

        // Part B: Saturate worker-side 32-thread pool during final close -> fails explicitly and
        // never transitions to PREPARE_CLOSE when saturation persists.
        CountDownLatch saturated = new CountDownLatch(32);
        CountDownLatch releaseSaturation = new CountDownLatch(1);
        try (PipedInputStream c2wIn = new PipedInputStream(1024 * 1024);
                PipedOutputStream c2wOut = new PipedOutputStream(c2wIn);
                PipedInputStream w2cIn = new PipedInputStream(1024 * 1024);
                PipedOutputStream w2cOut = new PipedOutputStream(w2cIn);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, c2wIn, w2cOut, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, w2cIn, c2wOut, e -> {})) {
            worker.start(
                    (command, data) -> {
                        if ("block".equals(command)) {
                            saturated.countDown();
                            releaseSaturation.await(15, TimeUnit.SECONDS);
                            return "done";
                        }
                        if ("master".equals(command)) {
                            Operation op = data.readObject();
                            assertTrue(op instanceof LastCheckpointNotifyOperation);
                            return null;
                        }
                        return null;
                    });
            child.start((command, data) -> null);

            List<CompletableFuture<Object>> blockers = new ArrayList<>();
            for (int i = 0; i < 32; i++) {
                blockers.add(child.request("block"));
            }
            assertTrue(saturated.await(10, TimeUnit.SECONDS));

            TaskGateway gateway =
                    new TaskGateway() {
                        @Override
                        public <E> CompletableFuture<E> sendToMaster(Operation op) {
                            return child.request("master", op);
                        }

                        @Override
                        public <E> CompletableFuture<E> sendToMember(
                                Operation op, Address address) {
                            return child.request("member", op, address);
                        }
                    };
            TaskExecutionService childService = Mockito.mock(TaskExecutionService.class);
            Mockito.when(childService.getWorkerGateway()).thenReturn(gateway);

            SourceSplitEnumeratorTask<?> enumerator =
                    new SourceSplitEnumeratorTask<>(
                            75002L,
                            new TaskLocation(new TaskGroupLocation(75002L, 1, 1L), 1L, 0),
                            null);
            enumerator.setTaskExecutionContext(
                    new TaskExecutionContext(enumerator, null, null, childService));
            ReflectionUtils.setField(
                    enumerator,
                    SourceSplitEnumeratorTask.class,
                    "currState",
                    SeaTunnelTaskState.RUNNING);
            ReflectionUtils.setField(enumerator, AbstractTask.class, "prepareCloseStatus", true);

            // While pool stays saturated past bounded retries, call() MUST fail with busy instead
            // of moving to PREPARE_CLOSE.
            Exception failure = assertThrows(Exception.class, enumerator::call);
            assertTrue(hasCause(failure, JobProcessBusyException.class));
            assertEquals(
                    SeaTunnelTaskState.RUNNING,
                    ReflectionUtils.getField(
                                    enumerator, SourceSplitEnumeratorTask.class, "currState")
                            .orElse(null));

            // Once saturation clears, retry succeeds and transitions cleanly to PREPARE_CLOSE.
            releaseSaturation.countDown();
            for (CompletableFuture<Object> b : blockers) {
                assertEquals("done", b.get(10, TimeUnit.SECONDS));
            }
            enumerator.call();
            assertEquals(
                    SeaTunnelTaskState.PREPARE_CLOSE,
                    ReflectionUtils.getField(
                                    enumerator, SourceSplitEnumeratorTask.class, "currState")
                            .orElse(null));
        } finally {
            releaseSaturation.countDown();
        }
    }

    /**
     * F6: A short batch job (shorter than job-metrics-backup-interval) in process mode must retain
     * its final source and sink counters in JobHistoryService after the child exits, matching
     * thread mode with no double counting across pipelines or retries.
     */
    @Test
    @Timeout(60)
    void finishedBatchJobRetainsFinalWorkerMetricsMatchingThreadMode() throws Exception {
        // Thread-mode baseline (jobProcessLimit = 0).
        long threadJobId =
                instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        runBatchJobToCompletion(threadJobId, "batch_fake_to_console.conf");
        JobMetrics threadMetrics =
                server.getCoordinatorService().getJobHistoryService().getJobMetrics(threadJobId);
        long threadSourceCount = sumMetric(threadMetrics, SOURCE_RECEIVED_COUNT);
        long threadSinkCount = sumMetric(threadMetrics, SINK_WRITE_COUNT);
        assertTrue(threadSourceCount > 0, "Expected positive source count in thread mode");
        assertEquals(threadSourceCount, threadSinkCount);

        // Process-mode run with 60s backup interval (much longer than job runtime).
        EngineConfig processConfig = new EngineConfig();
        processConfig.setJobProcessLimit(2);
        processConfig.setJobMetricsBackupInterval(60);
        TaskExecutionService executionService = server.getTaskExecutionService();
        try (JobProcessManager manager =
                new JobProcessManager(
                        executionService,
                        processConfig,
                        server.getEngineContext().getStateStores(),
                        CompletableFuture.EXECUTOR,
                        null)) {
            ReflectionUtils.setField(
                    executionService, TaskExecutionService.class, "processes", manager);
            try {
                long processJobId =
                        instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
                runBatchJobToCompletion(processJobId, "batch_fake_to_console.conf");
                JobMetrics processMetrics =
                        server.getCoordinatorService()
                                .getJobHistoryService()
                                .getJobMetrics(processJobId);
                long processSourceCount = sumMetric(processMetrics, SOURCE_RECEIVED_COUNT);
                long processSinkCount = sumMetric(processMetrics, SINK_WRITE_COUNT);
                assertEquals(threadSourceCount, processSourceCount);
                assertEquals(threadSinkCount, processSinkCount);

                // Run a second batch job on the same manager to confirm clean() removed prior
                // retained metrics and there is no double counting.
                long secondProcessJobId =
                        instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
                runBatchJobToCompletion(secondProcessJobId, "batch_fake_to_console.conf");
                JobMetrics secondMetrics =
                        server.getCoordinatorService()
                                .getJobHistoryService()
                                .getJobMetrics(secondProcessJobId);
                assertEquals(threadSourceCount, sumMetric(secondMetrics, SOURCE_RECEIVED_COUNT));
                assertEquals(threadSinkCount, sumMetric(secondMetrics, SINK_WRITE_COUNT));
            } finally {
                ReflectionUtils.setField(
                        executionService, TaskExecutionService.class, "processes", null);
            }
        }
    }

    private void runBatchJobToCompletion(long jobId, String confPath) {
        LogicalDag logicalDag =
                TestUtils.createTestLogicalPlan(confPath, Long.toString(jobId), jobId);
        JobImmutableInformation jobInfo =
                new JobImmutableInformation(
                        jobId,
                        "batch-metrics-" + jobId,
                        false,
                        nodeEngine.getSerializationService(),
                        logicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());
        Data data = nodeEngine.getSerializationService().toData(jobInfo);
        PassiveCompletableFuture<Void> submitted =
                server.getCoordinatorService().submitJob(jobId, data, false);
        submitted.join();
        await().atMost(30, TimeUnit.SECONDS)
                .until(
                        () ->
                                server.getCoordinatorService().getJobStatus(jobId)
                                        == JobStatus.FINISHED);
    }

    private static long sumMetric(JobMetrics metrics, String name) {
        long total = 0L;
        for (Measurement measurement : metrics.get(name)) {
            total += ((Number) measurement.value()).longValue();
        }
        return total;
    }

    private static boolean hasCause(Throwable error, Class<? extends Throwable> type) {
        Throwable cursor = error;
        while (cursor != null) {
            if (type.isInstance(cursor)) {
                return true;
            }
            cursor = cursor.getCause();
        }
        return false;
    }

    private TaskGroupImmutableInformation singleTaskInfo(
            long jobId, long executionId, TaskGroupLocation group, TestTask task) {
        return new TaskGroupImmutableInformation(
                jobId,
                executionId,
                TaskGroupType.DEFAULT,
                group,
                "regression-" + executionId,
                List.of(nodeEngine.getSerializationService().toData(task)),
                List.of(emptySet()),
                List.of(emptySet()));
    }
}
