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

import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.api.event.EventProcessor;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.PendingJobInfo;
import org.apache.seatunnel.engine.server.execution.PendingSourceState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.operation.PrintMessageOperation;
import org.apache.seatunnel.engine.server.operation.ReturnRetryTimesOperation;
import org.apache.seatunnel.engine.server.operation.SubmitJobOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.operation.ReportMetricsOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;
import org.apache.seatunnel.engine.server.utils.PeekBlockingQueue;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junitpioneer.jupiter.SetEnvironmentVariable;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.config.Config;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.logging.ILogger;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.exception.RetryableHazelcastException;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.properties.ClusterProperty;
import lombok.extern.slf4j.Slf4j;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.seatunnel.engine.core.classloader.DefaultClassLoaderService.SKIP_CHECK_JAR;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.doThrow;

@Slf4j
public class CoordinatorServiceTest {
    @Test
    void testTerminalZombieJobShouldNotRestartAfterMasterSwitch() {
        String clusterName =
                TestUtils.getClusterName(
                        "CoordinatorServiceTest_testTerminalZombieJobShouldNotRestartAfterMasterSwitch");

        // instance1: initial master
        HazelcastInstanceImpl instance1 =
                createHazelcastInstanceWithJoinPortTryCount(clusterName, 100);
        SeaTunnelServer server1 =
                instance1.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);

        await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(server1.isMasterNode());
                            Assertions.assertTrue(
                                    server1.getCoordinatorService().isCoordinatorActive());
                        });

        // instance2: survives the master switch
        HazelcastInstanceImpl instance2 =
                createHazelcastInstanceWithJoinPortTryCount(clusterName, 100);
        SeaTunnelServer server2 =
                instance2.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);

        await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        2, instance1.getCluster().getMembers().size()));

        long jobId = instance1.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();

        LogicalDag logicalDag =
                TestUtils.createTestLogicalPlan(
                        "stream_fake_to_console.conf", "terminal-zombie-master-switch-test", jobId);

        JobImmutableInformation jobImmutableInfo =
                new JobImmutableInformation(
                        jobId,
                        "Test",
                        instance1.getSerializationService(),
                        logicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());

        Data jobData = instance1.getSerializationService().toData(jobImmutableInfo);

        CoordinatorService coordinatorService = server1.getCoordinatorService();
        coordinatorService
                .submitJob(jobId, jobData, jobImmutableInfo.isStartWithSavePoint())
                .join();

        await().atMost(20, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, coordinatorService.getJobStatus(jobId)));

        // Collect restore keys before the job is terminated.
        JobMaster jobMaster = coordinatorService.getJobMaster(jobId);
        Assertions.assertNotNull(jobMaster);

        List<PipelineLocation> pipelineLocations = new ArrayList<>();
        List<TaskGroupLocation> taskGroupLocations = new ArrayList<>();
        for (SubPlan subPlan : jobMaster.getPhysicalPlan().getPipelineList()) {
            pipelineLocations.add(subPlan.getPipelineLocation());
            subPlan.getCoordinatorVertexList()
                    .forEach(vertex -> taskGroupLocations.add(vertex.getTaskGroupLocation()));
            subPlan.getPhysicalVertexList()
                    .forEach(vertex -> taskGroupLocations.add(vertex.getTaskGroupLocation()));
        }

        // 1) Terminate the real job first.
        coordinatorService.cancelJob(jobId).join();

        await().atMost(120, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            JobStatus status = coordinatorService.getJobStatus(jobId);
                            Assertions.assertTrue(
                                    status == JobStatus.CANCELING || status == JobStatus.CANCELED,
                                    "Expected job status to be CANCELING or CANCELED, but got "
                                            + status);
                        });

        // Ensure the real execution is gone before injecting stale zombie metadata.
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(
                                    allTaskGroupsInactive(server1, taskGroupLocations));
                            Assertions.assertTrue(
                                    allTaskGroupsInactive(server2, taskGroupLocations));
                        });

        // 2) Re-inject stale terminal metadata using the locations we collected earlier.
        IMap<Long, org.apache.seatunnel.engine.core.job.JobInfo> runningJobInfoIMap =
                instance1.getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateIMap =
                instance1.getMap(Constant.IMAP_RUNNING_JOB_STATE);

        runningJobInfoIMap.put(
                jobId,
                new org.apache.seatunnel.engine.core.job.JobInfo(
                        System.currentTimeMillis(), jobData));
        runningJobStateIMap.put(jobId, JobStatus.CANCELED);

        for (PipelineLocation pipelineLocation : pipelineLocations) {
            runningJobStateIMap.put(pipelineLocation, PipelineStatus.CANCELED);
        }
        for (TaskGroupLocation taskGroupLocation : taskGroupLocations) {
            runningJobStateIMap.put(taskGroupLocation, ExecutionState.CANCELED);
        }

        Assertions.assertTrue(
                runningJobInfoIMap.containsKey(jobId),
                "Zombie job metadata should be present before master switch");

        // 3) Trigger master switch.
        instance1.shutdown();

        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(server2.isMasterNode());
                            Assertions.assertTrue(
                                    server2.getCoordinatorService().isCoordinatorActive());
                        });

        // 4) Metadata should be cleaned up on the new master.
        IMap<Long, org.apache.seatunnel.engine.core.job.JobInfo> runningJobInfoOnInstance2 =
                instance2.getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Object, Object> runningJobStateOnInstance2 =
                instance2.getMap(Constant.IMAP_RUNNING_JOB_STATE);

        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertFalse(
                                    runningJobInfoOnInstance2.containsKey(jobId),
                                    "Zombie job must be removed from runningJobInfoIMap");
                            Assertions.assertFalse(
                                    runningJobStateOnInstance2.containsKey(jobId),
                                    "Zombie job must be removed from runningJobStateIMap");
                        });

        // 5) The important assertion:
        // terminal zombie metadata must NOT cause tasks to start running again.
        await().during(10, TimeUnit.SECONDS)
                .atMost(20, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            for (TaskGroupLocation location : taskGroupLocations) {
                                TaskGroupContext activeExecutionContext = null;
                                try {
                                    activeExecutionContext =
                                            server2.getTaskExecutionService()
                                                    .getActiveExecutionContext(location);
                                } catch (Exception e) {
                                }
                                Assertions.assertNull(
                                        activeExecutionContext,
                                        "Terminal zombie job should not be re-executed after "
                                                + "master switch: "
                                                + location);
                            }
                        });

        instance2.shutdown();
    }

    private boolean allTaskGroupsInactive(
            SeaTunnelServer server, List<TaskGroupLocation> taskGroupLocations) {
        for (TaskGroupLocation location : taskGroupLocations) {
            try {
                TaskGroupContext context =
                        server.getTaskExecutionService().getActiveExecutionContext(location);
                if (context != null) {
                    return false;
                }
            } catch (Exception e) {
                continue;
            }
        }
        return true;
    }

    @Test
    public void testMasterNodeActive() {
        String clusterName =
                TestUtils.getClusterName("CoordinatorServiceTest_testMasterNodeActive");
        HazelcastInstanceImpl instance1 =
                createHazelcastInstanceWithJoinPortTryCount(clusterName, 100);
        HazelcastInstanceImpl instance2 =
                createHazelcastInstanceWithJoinPortTryCount(clusterName, 100);

        SeaTunnelServer server1 =
                instance1.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        SeaTunnelServer server2 =
                instance2.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);

        await().atMost(20000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(2, instance1.getCluster().getMembers().size());
                            Assertions.assertEquals(2, instance2.getCluster().getMembers().size());
                            Assertions.assertTrue(server1.isMasterNode());
                            Assertions.assertFalse(server2.isMasterNode());
                        });

        CoordinatorService coordinatorService1 = server1.getCoordinatorService();
        Assertions.assertTrue(coordinatorService1.isCoordinatorActive());

        Assertions.assertThrows(
                SeaTunnelEngineException.class, () -> server2.getCoordinatorService());

        // shutdown instance1
        instance1.shutdown();
        await().atMost(20000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            try {
                                Assertions.assertTrue(server2.isMasterNode());
                                CoordinatorService coordinatorService =
                                        server2.getCoordinatorService();
                                Assertions.assertTrue(coordinatorService.isCoordinatorActive());
                            } catch (SeaTunnelEngineException e) {
                                Assertions.fail("Should not throw SeaTunnelEngineException here.");
                            }
                        });
        instance2.shutdown();
    }

    @Test
    void testCheckNewActiveMasterCanSchedulePendingQueue() throws Exception {
        AtomicBoolean masterFlag = new AtomicBoolean(false);
        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        Mockito.when(server.isMasterNode()).thenAnswer(invocation -> masterFlag.get());
        CoordinatorService coordinatorService = newMockCoordinatorService(server);
        try {
            CountDownLatch runLatch = new CountDownLatch(1);
            JobMaster jobMaster = enqueueMockPendingJob(coordinatorService, 10001L, runLatch);

            masterFlag.set(true);
            invokeCheckNewActiveMaster(coordinatorService);

            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertTrue(coordinatorService.isCoordinatorActive()));
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertEquals(0L, runLatch.getCount()));
            Mockito.verify(jobMaster, Mockito.times(1)).run();
        } finally {
            coordinatorService.shutdown();
        }
    }

    @Test
    void testFailoverStopsOldPendingQueueAndNewCoordinatorCanSchedule() throws Exception {
        AtomicBoolean oldMasterFlag = new AtomicBoolean(false);
        SeaTunnelServer oldServer = Mockito.mock(SeaTunnelServer.class);
        Mockito.when(oldServer.isMasterNode()).thenAnswer(invocation -> oldMasterFlag.get());
        CoordinatorService oldCoordinator = newMockCoordinatorService(oldServer);
        try {
            oldMasterFlag.set(true);
            invokeCheckNewActiveMaster(oldCoordinator);

            await().atMost(15, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertTrue(oldCoordinator.isCoordinatorActive()));

            oldMasterFlag.set(false);
            invokeCheckNewActiveMaster(oldCoordinator);
            Assertions.assertTrue(getCoordinatorExecutor(oldCoordinator).isShutdown());

            CountDownLatch oldRunLatch = new CountDownLatch(1);
            JobMaster oldPendingJob = enqueueMockPendingJob(oldCoordinator, 20001L, oldRunLatch);
            Assertions.assertTrue(oldCoordinator.getPendingJobQueue().contains(20001L));
            await().during(1, TimeUnit.SECONDS)
                    .atMost(2, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertEquals(1L, oldRunLatch.getCount()));
            Mockito.verify(oldPendingJob, Mockito.never()).run();
            Assertions.assertTrue(
                    oldCoordinator.getPendingJobQueue().contains(20001L),
                    "old coordinator pending queue should not be consumed after failover");

            AtomicBoolean newMasterFlag = new AtomicBoolean(false);
            SeaTunnelServer newServer = Mockito.mock(SeaTunnelServer.class);
            Mockito.when(newServer.isMasterNode()).thenAnswer(invocation -> newMasterFlag.get());
            CoordinatorService newCoordinator = newMockCoordinatorService(newServer);
            try {
                CountDownLatch newRunLatch = new CountDownLatch(1);
                JobMaster newPendingJob =
                        enqueueMockPendingJob(newCoordinator, 30001L, newRunLatch);

                newMasterFlag.set(true);
                invokeCheckNewActiveMaster(newCoordinator);

                await().atMost(30, TimeUnit.SECONDS)
                        .untilAsserted(
                                () -> Assertions.assertTrue(newCoordinator.isCoordinatorActive()));
                await().atMost(30, TimeUnit.SECONDS)
                        .untilAsserted(() -> Assertions.assertEquals(0L, newRunLatch.getCount()));
                Mockito.verify(newPendingJob, Mockito.times(1)).run();
                Assertions.assertFalse(newCoordinator.getPendingJobQueue().contains(30001L));
            } finally {
                newCoordinator.shutdown();
            }
        } finally {
            if (!getCoordinatorExecutor(oldCoordinator).isShutdown()) {
                oldCoordinator.shutdown();
            }
        }
    }

    /**
     * Concurrent {@code checkNewActiveMaster()} calls must activate the coordinator exactly once.
     *
     * <p>Regression test for a race in which two threads both observed {@code isActive == false}
     * and both ran the activation block, bumping the pending-job schedule epoch twice without any
     * step-down in between. The scheduler thread started by the first activation then saw its own
     * epoch as stale after {@code preApplyResources()} returned and discarded the job it had
     * already reserved — interrupting its JobMaster and dropping it from {@code pendingJobQueue} —
     * even though the node never lost master ownership. Because no {@code
     * clearCoordinatorService()} ran, nothing rebuilt that entry, so the job was silently lost and
     * never ran. This surfaced as a 30s {@code ConditionTimeoutException} in {@link
     * #testFailoverStopsOldPendingQueueAndNewCoordinatorCanSchedule()}, whose reflective {@code
     * checkNewActiveMaster()} call could interleave with the constructor-scheduled
     * masterActiveListener tick.
     */
    @Test
    void testConcurrentMasterActivationActivatesOnceAndKeepsPendingJob() throws Exception {
        // Start as non-master so the constructor-scheduled masterActiveListener cannot activate
        // before we stop it; that keeps this test's two threads the only activation drivers.
        AtomicBoolean masterFlag = new AtomicBoolean(false);
        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        Mockito.when(server.isMasterNode()).thenAnswer(invocation -> masterFlag.get());
        CoordinatorService coordinatorService = newMockCoordinatorService(server);
        int activationThreads = 4;
        ExecutorService activationPool = Executors.newFixedThreadPool(activationThreads);
        try {
            CountDownLatch runLatch = new CountDownLatch(1);
            JobMaster pendingJob = enqueueMockPendingJob(coordinatorService, 80001L, runLatch);
            long epochBefore = getPendingJobScheduleEpoch(coordinatorService).get();

            masterFlag.set(true);
            CyclicBarrier startTogether = new CyclicBarrier(activationThreads);
            List<Future<?>> activations = new ArrayList<>();
            for (int i = 0; i < activationThreads; i++) {
                activations.add(
                        activationPool.submit(
                                () -> {
                                    startTogether.await(30, TimeUnit.SECONDS);
                                    invokeCheckNewActiveMaster(coordinatorService);
                                    return null;
                                }));
            }
            for (Future<?> activation : activations) {
                activation.get(60, TimeUnit.SECONDS);
            }

            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertTrue(coordinatorService.isCoordinatorActive()));
            Assertions.assertEquals(
                    epochBefore + 1,
                    getPendingJobScheduleEpoch(coordinatorService).get(),
                    "concurrent checkNewActiveMaster calls must bump the schedule epoch only once");
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertEquals(0L, runLatch.getCount()));
            Mockito.verify(pendingJob, Mockito.times(1)).run();
            Mockito.verify(pendingJob, Mockito.never()).interrupt();
            Assertions.assertFalse(coordinatorService.getPendingJobQueue().contains(80001L));
        } finally {
            activationPool.shutdownNow();
            shutdownCoordinatorIfRunning(coordinatorService);
        }
    }

    private AtomicLong getPendingJobScheduleEpoch(CoordinatorService coordinatorService) {
        return ReflectionUtils.getField(coordinatorService, "pendingJobScheduleEpoch")
                .map(AtomicLong.class::cast)
                .orElseThrow(
                        () ->
                                new AssertionError(
                                        "Failed to get pendingJobScheduleEpoch by reflection"));
    }

    @Test
    void testCheckNewActiveMasterIsIdempotentWhenAlreadyActive() throws Exception {
        AtomicBoolean masterFlag = new AtomicBoolean(false);
        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        Mockito.when(server.isMasterNode()).thenAnswer(invocation -> masterFlag.get());
        CoordinatorService coordinatorService = newMockCoordinatorService(server);
        try {
            CountDownLatch runLatch = new CountDownLatch(1);
            JobMaster jobMaster = enqueueMockPendingJob(coordinatorService, 40001L, runLatch);

            masterFlag.set(true);
            invokeCheckNewActiveMaster(coordinatorService);
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertTrue(coordinatorService.isCoordinatorActive()));
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertEquals(0L, runLatch.getCount()));

            invokeCheckNewActiveMaster(coordinatorService);
            await().during(1, TimeUnit.SECONDS)
                    .atMost(2, TimeUnit.SECONDS)
                    .untilAsserted(() -> Mockito.verify(jobMaster, Mockito.times(1)).run());
        } finally {
            coordinatorService.shutdown();
        }
    }

    @Test
    void testPendingJobSchedulerIgnoresJobReservedByPreviousScheduler() throws Exception {
        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        CoordinatorService coordinatorService = newMockCoordinatorService(server);
        CountDownLatch firstScheduleStarted = new CountDownLatch(1);
        CountDownLatch allowFirstScheduleToFinish = new CountDownLatch(1);
        try {
            CountDownLatch runLatch = new CountDownLatch(1);
            JobMaster jobMaster = enqueueMockPendingJob(coordinatorService, 70001L, runLatch);
            AtomicBoolean firstSchedule = new AtomicBoolean(true);
            Mockito.when(jobMaster.preApplyResources())
                    .thenAnswer(
                            invocation -> {
                                if (firstSchedule.compareAndSet(true, false)) {
                                    firstScheduleStarted.countDown();
                                    allowFirstScheduleToFinish.await();
                                }
                                return true;
                            });

            ReflectionUtils.setField(coordinatorService, "isActive", true);
            invokePendingJobScheduler(coordinatorService);
            Assertions.assertTrue(firstScheduleStarted.await(5, TimeUnit.SECONDS));

            ReflectionUtils.setField(coordinatorService, "isActive", false);
            ReflectionUtils.setField(coordinatorService, "isActive", true);
            invokePendingJobScheduler(coordinatorService);

            await().during(500, TimeUnit.MILLISECONDS)
                    .atMost(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Mockito.verify(jobMaster, Mockito.times(1)).preApplyResources());

            allowFirstScheduleToFinish.countDown();
            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertFalse(
                                            coordinatorService
                                                    .getPendingJobQueue()
                                                    .contains(70001L)));
            Mockito.verify(jobMaster, Mockito.atMostOnce()).run();
        } finally {
            allowFirstScheduleToFinish.countDown();
            shutdownCoordinatorIfRunning(coordinatorService);
        }
    }

    @Test
    void testPendingJobSchedulerCanAdvanceNextJobWhenPreviousResourceCheckBlocks()
            throws Exception {
        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        CoordinatorService coordinatorService = newMockCoordinatorService(server);
        CountDownLatch firstScheduleStarted = new CountDownLatch(1);
        CountDownLatch allowFirstScheduleToFinish = new CountDownLatch(1);
        try {
            JobMaster blockedJobMaster =
                    enqueueMockPendingJob(coordinatorService, 80001L, new CountDownLatch(1));
            Mockito.when(blockedJobMaster.preApplyResources())
                    .thenAnswer(
                            invocation -> {
                                firstScheduleStarted.countDown();
                                while (!allowFirstScheduleToFinish.await(
                                        100, TimeUnit.MILLISECONDS)) {
                                    // Simulate a resource request that does not react immediately
                                    // to master demotion or scheduler replacement.
                                }
                                return true;
                            });

            ReflectionUtils.setField(coordinatorService, "isActive", true);
            invokePendingJobScheduler(coordinatorService);
            Assertions.assertTrue(firstScheduleStarted.await(5, TimeUnit.SECONDS));

            JobMaster secondJobMaster =
                    enqueueMockPendingJob(coordinatorService, 80002L, new CountDownLatch(1));
            invokePendingJobScheduler(coordinatorService);

            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Mockito.verify(secondJobMaster, Mockito.times(1))
                                        .preApplyResources();
                                Assertions.assertFalse(
                                        coordinatorService.getPendingJobQueue().contains(80002L));
                            });
            Mockito.verify(blockedJobMaster, Mockito.times(1)).preApplyResources();
        } finally {
            allowFirstScheduleToFinish.countDown();
            shutdownCoordinatorIfRunning(coordinatorService);
        }
    }

    @Test
    void testClearCoordinatorServiceDropsPendingJobsUnderRejectStrategy() throws Exception {
        // Regression test for the duplicate-dispatch gap on the default REJECT schedule strategy:
        // when the coordinator is cleared while a scheduler is blocked inside preApplyResources,
        // the interrupted PendingJobInfo must NOT survive in pendingJobQueue, otherwise a
        // restored scheduler (post same-node master flap-back) could re-dispatch the poisoned
        // JobMaster after a fresh PendingJobInfo under the same job id has been enqueued.
        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        EngineConfig engineConfig = new EngineConfig();
        engineConfig.setScheduleStrategy(ScheduleStrategy.REJECT);
        CoordinatorService coordinatorService = newMockCoordinatorService(server, engineConfig);
        ExecutorService schedulerExecutor = Executors.newSingleThreadExecutor();
        CountDownLatch firstScheduleStarted = new CountDownLatch(1);
        CountDownLatch allowFirstScheduleToFinish = new CountDownLatch(1);
        try {
            JobMaster blockedJobMaster =
                    enqueueMockPendingJob(coordinatorService, 90001L, new CountDownLatch(1));
            Mockito.when(blockedJobMaster.preApplyResources())
                    .thenAnswer(
                            invocation -> {
                                firstScheduleStarted.countDown();
                                allowFirstScheduleToFinish.await();
                                return true;
                            });

            ReflectionUtils.setField(coordinatorService, "isActive", true);
            // This instance must not leave its coordinator pool available to run a competing
            // scheduler while the controlled scheduler performs the single test pass below.
            getCoordinatorExecutor(coordinatorService).shutdownNow();
            Future<?> schedulerFuture =
                    schedulerExecutor.submit(
                            () -> {
                                try {
                                    invokePendingJobSchedule(
                                            coordinatorService,
                                            getPendingJobScheduleEpoch(coordinatorService).get());
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            });

            // Invoke one production scheduling pass directly so this regression does not depend
            // on a long-lived scheduler thread being dispatched before the assertion window.
            Assertions.assertTrue(
                    firstScheduleStarted.await(5, TimeUnit.SECONDS),
                    "pending-job scheduling should enter resource pre-application");

            // Simulate a master step-down. The blocked JobMaster is interrupted; the
            // PendingJobInfo must be dropped from the queue so a later restore cannot
            // re-dispatch the poisoned instance.
            invokeClearCoordinatorService(coordinatorService);

            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertFalse(
                                        coordinatorService.getPendingJobQueue().contains(90001L));
                                Mockito.verify(blockedJobMaster, Mockito.atLeastOnce()).interrupt();
                            });
            allowFirstScheduleToFinish.countDown();
            schedulerFuture.get(5, TimeUnit.SECONDS);
        } finally {
            allowFirstScheduleToFinish.countDown();
            schedulerExecutor.shutdownNow();
            shutdownCoordinatorIfRunning(coordinatorService);
        }
    }

    @Test
    void testPendingJobWithInsufficientResourceRespectsWaitStrategy() throws Exception {
        AtomicBoolean masterFlag = new AtomicBoolean(false);
        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        Mockito.when(server.isMasterNode()).thenAnswer(invocation -> masterFlag.get());

        EngineConfig engineConfig = new EngineConfig();
        engineConfig.setScheduleStrategy(ScheduleStrategy.WAIT);
        CoordinatorService coordinatorService = newMockCoordinatorService(server, engineConfig);
        try {
            CountDownLatch runLatch = new CountDownLatch(1);
            JobMaster jobMaster =
                    enqueueMockPendingJob(coordinatorService, 50001L, runLatch, false);

            masterFlag.set(true);
            invokeCheckNewActiveMaster(coordinatorService);
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertTrue(coordinatorService.isCoordinatorActive()));
            await().during(1, TimeUnit.SECONDS)
                    .atMost(2, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertEquals(1L, runLatch.getCount()));

            Mockito.verify(jobMaster, Mockito.never()).run();
            Assertions.assertTrue(coordinatorService.getPendingJobQueue().contains(50001L));
        } finally {
            coordinatorService.shutdown();
        }
    }

    @Test
    void testPendingJobWithInsufficientResourceRespectsRejectStrategy() throws Exception {
        AtomicBoolean masterFlag = new AtomicBoolean(false);
        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        Mockito.when(server.isMasterNode()).thenAnswer(invocation -> masterFlag.get());

        EngineConfig engineConfig = new EngineConfig();
        engineConfig.setScheduleStrategy(ScheduleStrategy.REJECT);
        CoordinatorService coordinatorService = newMockCoordinatorService(server, engineConfig);
        try {
            CountDownLatch runLatch = new CountDownLatch(1);
            JobMaster jobMaster =
                    enqueueMockPendingJob(coordinatorService, 60001L, runLatch, false);

            masterFlag.set(true);
            invokeCheckNewActiveMaster(coordinatorService);
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertTrue(coordinatorService.isCoordinatorActive()));
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertFalse(
                                            coordinatorService
                                                    .getPendingJobQueue()
                                                    .contains(60001L)));

            Mockito.verify(jobMaster, Mockito.never()).run();
            Assertions.assertEquals(1L, runLatch.getCount());
        } finally {
            coordinatorService.shutdown();
        }
    }

    private HazelcastInstanceImpl createHazelcastInstanceWithJoinPortTryCount(
            String clusterName, int joinPortTryCount) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(clusterName);
        seaTunnelConfig
                .getHazelcastConfig()
                .setProperty("hazelcast.tcp.join.port.try.count", String.valueOf(joinPortTryCount));
        return SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
    }

    /**
     * Boots a single-node cluster on a free port. The member list names the port explicitly: a
     * port-less member is expanded to the whole port range by the joiner, and the claim rounds
     * against the other, closed ports of the range make the join of a lone member stall until
     * {@code hazelcast.max.join.seconds} on some machines. With the explicit port the only
     * candidate is the member itself, so the join is immediate.
     */
    private HazelcastInstanceImpl createHazelcastInstanceOnFreePort(String clusterName) {
        int port = TestUtils.getAvailablePort();
        Config hazelcastConfig =
                Config.loadFromString(
                        "hazelcast:\n"
                                + "  cluster-name: "
                                + clusterName
                                + "\n"
                                + "  network:\n"
                                + "    join:\n"
                                + "      tcp-ip:\n"
                                + "        enabled: true\n"
                                + "        member-list:\n"
                                + "          - 127.0.0.1:"
                                + port
                                + "\n"
                                + "    port:\n"
                                + "      auto-increment: false\n"
                                + "      port: "
                                + port
                                + "\n"
                                + "  properties:\n"
                                + "    hazelcast.logging.type: log4j2\n");
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.setHazelcastConfig(hazelcastConfig);
        return SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
    }

    private CoordinatorService newMockCoordinatorService(SeaTunnelServer server) {
        return newMockCoordinatorService(server, new EngineConfig());
    }

    private CoordinatorService newMockCoordinatorService(
            SeaTunnelServer server, EngineConfig engineConfig) {
        NodeEngineImpl nodeEngine = Mockito.mock(NodeEngineImpl.class);
        ILogger logger = Mockito.mock(ILogger.class);
        HazelcastInstanceImpl hazelcastInstance = Mockito.mock(HazelcastInstanceImpl.class);
        IMap<Object, Object> map = Mockito.mock(IMap.class);
        Mockito.when(map.entrySet()).thenReturn(Collections.emptySet());
        Mockito.when(nodeEngine.getLogger(Mockito.any(Class.class))).thenReturn(logger);
        Mockito.when(nodeEngine.getHazelcastInstance()).thenReturn(hazelcastInstance);
        Mockito.when(hazelcastInstance.getMap(Mockito.anyString())).thenReturn(map);
        SeaTunnelEngineContext engineContext = Mockito.mock(SeaTunnelEngineContext.class);
        Mockito.when(server.getEngineContext()).thenReturn(engineContext);

        CoordinatorService coordinatorService =
                new CoordinatorService(nodeEngine, server, server.getEngineContext(), engineConfig);
        stopCoordinatorSchedulers(coordinatorService);
        return coordinatorService;
    }

    private void stopCoordinatorSchedulers(CoordinatorService coordinatorService) {
        // The listener starts with zero delay. It must be fully stopped before tests mutate
        // isActive; otherwise a late ownership poll can call clearCoordinatorService() and shut
        // down the executor that the test uses to run its scheduler.
        ReflectionUtils.getField(coordinatorService, "masterActiveListener")
                .map(ScheduledExecutorService.class::cast)
                .ifPresent(this::shutdownScheduler);
        ReflectionUtils.getField(coordinatorService, "pipelineCleanupScheduler")
                .map(ScheduledExecutorService.class::cast)
                .ifPresent(this::shutdownScheduler);
        Assertions.assertFalse(
                getCoordinatorExecutor(coordinatorService).isShutdown(),
                "Coordinator test scheduler cleanup must not shut down the coordinator executor");
    }

    private void shutdownScheduler(ScheduledExecutorService scheduler) {
        scheduler.shutdownNow();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Scheduler did not stop in time");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while stopping scheduler", e);
        }
    }

    private void invokePendingJobScheduler(CoordinatorService coordinatorService) throws Exception {
        Method method = CoordinatorService.class.getDeclaredMethod("startPendingJobScheduleThread");
        method.setAccessible(true);
        method.invoke(coordinatorService);
    }

    private void invokePendingJobSchedule(CoordinatorService coordinatorService, long scheduleEpoch)
            throws Exception {
        Method method =
                CoordinatorService.class.getDeclaredMethod("pendingJobSchedule", long.class);
        method.setAccessible(true);
        method.invoke(coordinatorService, scheduleEpoch);
    }

    private JobMaster enqueueMockPendingJob(
            CoordinatorService coordinatorService, long jobId, CountDownLatch runLatch) {
        return enqueueMockPendingJob(coordinatorService, jobId, runLatch, true);
    }

    private JobMaster enqueueMockPendingJob(
            CoordinatorService coordinatorService,
            long jobId,
            CountDownLatch runLatch,
            boolean preApplyResourceResult) {
        JobMaster jobMaster = Mockito.mock(JobMaster.class);
        PhysicalPlan physicalPlan = Mockito.mock(PhysicalPlan.class);
        @SuppressWarnings("unchecked")
        PassiveCompletableFuture<JobResult> completionFuture =
                Mockito.mock(PassiveCompletableFuture.class);

        Mockito.when(jobMaster.getJobId()).thenReturn(jobId);
        Mockito.when(jobMaster.preApplyResources()).thenReturn(preApplyResourceResult);
        Mockito.when(jobMaster.getPhysicalPlan()).thenReturn(physicalPlan);
        Mockito.when(jobMaster.getJobMasterCompleteFuture()).thenReturn(completionFuture);
        Mockito.when(completionFuture.isCancelled()).thenReturn(false);
        Mockito.when(completionFuture.isCompletedExceptionally()).thenReturn(false);
        Mockito.when(physicalPlan.getJobFullName()).thenReturn("mock-job-" + jobId);
        Mockito.doAnswer(
                        invocation -> {
                            runLatch.countDown();
                            return null;
                        })
                .when(jobMaster)
                .run();

        try {
            coordinatorService
                    .getPendingJobQueue()
                    .put(new PendingJobInfo(PendingSourceState.SUBMIT, jobMaster));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Failed to enqueue mock pending job", e);
        }
        return jobMaster;
    }

    private ThreadPoolExecutor getCoordinatorExecutor(CoordinatorService coordinatorService) {
        return ReflectionUtils.getField(coordinatorService, "executorService")
                .map(ThreadPoolExecutor.class::cast)
                .orElseThrow(
                        () ->
                                new AssertionError(
                                        "Failed to get coordinator executorService by reflection"));
    }

    private void shutdownCoordinatorIfRunning(CoordinatorService coordinatorService) {
        if (!getCoordinatorExecutor(coordinatorService).isShutdown()) {
            coordinatorService.shutdown();
        }
    }

    @Test
    public void testSeaTunnelEngineRetryableExceptionOperationCanBeRetryByHazelcast() {

        int maxRetryCount = 3;
        ReturnRetryTimesOperation.resetRetryTimes();
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(
                        TestUtils.getClusterName(
                                "CoordinatorServiceTest_testSeaTunnelEngineRetryableExceptionOperationCanBeRetryByHazelcast"));
        // Keep the production retry contract intact while using a small test-only budget so CI
        // can still verify terminal exception propagation without waiting for 250 retries.
        seaTunnelConfig
                .getHazelcastConfig()
                .setProperty(
                        ClusterProperty.INVOCATION_MAX_RETRY_COUNT.getName(),
                        String.valueOf(maxRetryCount));
        seaTunnelConfig
                .getHazelcastConfig()
                .setProperty(ClusterProperty.INVOCATION_RETRY_PAUSE.getName(), "1");
        HazelcastInstanceImpl instance =
                SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
        try {
            CompletionException exception =
                    Assertions.assertThrows(
                            CompletionException.class,
                            () ->
                                    NodeEngineUtil.sendOperationToMemberNode(
                                                    instance.node.getNodeEngine(),
                                                    new ReturnRetryTimesOperation(),
                                                    instance.getCluster()
                                                            .getLocalMember()
                                                            .getAddress())
                                            .join());
            Assertions.assertTrue(
                    exception
                            .getCause()
                            .getMessage()
                            .contains(
                                    "Retryable exception occurred, retry times: " + maxRetryCount));
            Assertions.assertEquals(maxRetryCount, ReturnRetryTimesOperation.getRetryTimes());
        } finally {
            instance.shutdown();
        }
    }

    @Test
    void testShutdownDoesNotInterruptCoordinatorCleanupThread() throws Exception {
        HazelcastInstanceImpl instance =
                SeaTunnelServerStarter.createHazelcastInstance(
                        TestUtils.getClusterName(
                                "CoordinatorServiceTest_testShutdownDoesNotInterruptCoordinatorCleanupThread"));
        try {
            SeaTunnelServer server =
                    instance.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            await().atMost(20000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            server.getCoordinatorService().isCoordinatorActive()));

            CoordinatorService coordinatorService = server.getCoordinatorService();
            BlockingEventProcessor blockingEventProcessor = new BlockingEventProcessor();
            ReflectionUtils.setField(coordinatorService, "eventProcessor", blockingEventProcessor);

            ScheduledExecutorService masterActiveListener =
                    (ScheduledExecutorService)
                            ReflectionUtils.getField(coordinatorService, "masterActiveListener")
                                    .orElseThrow(
                                            () ->
                                                    new AssertionError(
                                                            "masterActiveListener not found"));

            Future<?> clearFuture =
                    masterActiveListener.submit(coordinatorService::clearCoordinatorService);
            Assertions.assertTrue(blockingEventProcessor.awaitCloseStarted(5, TimeUnit.SECONDS));

            Thread shutdownThread =
                    new Thread(coordinatorService::shutdown, "coordinator-service-shutdown-test");
            shutdownThread.start();

            blockingEventProcessor.releaseClose();

            shutdownThread.join(TimeUnit.SECONDS.toMillis(20));
            Assertions.assertFalse(shutdownThread.isAlive());
            clearFuture.get(20, TimeUnit.SECONDS);

            Assertions.assertEquals(1, blockingEventProcessor.getCloseCount());
            Assertions.assertFalse(blockingEventProcessor.wasInterrupted());
        } finally {
            instance.shutdown();
        }
    }

    @Test
    public void testInvocationFutureUseCompletableFutureExecutor() {
        HazelcastInstanceImpl instance =
                SeaTunnelServerStarter.createHazelcastInstance(
                        TestUtils.getClusterName(
                                "CoordinatorServiceTest_testInvocationFutureUseCompletableFutureExecutor"));
        try {
            NodeEngineUtil.sendOperationToMemberNode(
                            instance.node.getNodeEngine(),
                            new PrintMessageOperation("hello"),
                            instance.getCluster().getLocalMember().getAddress())
                    .whenComplete(
                            (aVoid, error) -> {
                                Assertions.assertTrue(
                                        Thread.currentThread()
                                                .getName()
                                                .startsWith("SeaTunnel-CompletableFuture-Thread"));
                            })
                    .join();

            NodeEngineUtil.sendOperationToMasterNode(
                            instance.node.getNodeEngine(), new PrintMessageOperation("hello"))
                    .whenCompleteAsync(
                            (aVoid, error) -> {
                                Assertions.assertTrue(
                                        Thread.currentThread()
                                                .getName()
                                                .startsWith("SeaTunnel-CompletableFuture-Thread"));
                            })
                    .join();
        } finally {
            instance.shutdown();
        }
    }

    private static final class BlockingEventProcessor implements EventProcessor {
        private final CountDownLatch closeStarted = new CountDownLatch(1);
        private final CountDownLatch releaseClose = new CountDownLatch(1);
        private final AtomicBoolean interrupted = new AtomicBoolean(false);
        private final AtomicInteger closeCount = new AtomicInteger(0);

        @Override
        public void process(Event event) {}

        @Override
        public void close() {
            closeCount.incrementAndGet();
            closeStarted.countDown();
            try {
                releaseClose.await();
            } catch (InterruptedException e) {
                interrupted.set(true);
                Thread.currentThread().interrupt();
            }
        }

        boolean awaitCloseStarted(long timeout, TimeUnit unit) throws InterruptedException {
            return closeStarted.await(timeout, unit);
        }

        void releaseClose() {
            releaseClose.countDown();
        }

        int getCloseCount() {
            return closeCount.get();
        }

        boolean wasInterrupted() {
            return interrupted.get();
        }
    }

    @Test
    void testCollectRunningWorkerAddressesIgnoresNullOwnedSlotProfiles() throws Exception {
        Set<Long> runningJobIds = Collections.singleton(1L);
        Assertions.assertTrue(
                CoordinatorService.collectRunningWorkerAddresses(null, runningJobIds).isEmpty());

        Address worker = new Address("127.0.0.1", 5801);
        Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfiles =
                new HashMap<>();
        ownedSlotProfiles.put(null, Collections.emptyMap());
        ownedSlotProfiles.put(new PipelineLocation(1L, 1), null);

        Map<TaskGroupLocation, SlotProfile> pipelineOwnedSlotProfiles = new HashMap<>();
        pipelineOwnedSlotProfiles.put(new TaskGroupLocation(1L, 1, 1L), null);
        pipelineOwnedSlotProfiles.put(
                new TaskGroupLocation(1L, 1, 2L), new SlotProfile(worker, 1, null, "slot-1"));
        pipelineOwnedSlotProfiles.put(
                new TaskGroupLocation(2L, 1, 1L), new SlotProfile(null, 2, null, "slot-2"));
        ownedSlotProfiles.put(new PipelineLocation(1L, 2), pipelineOwnedSlotProfiles);
        ownedSlotProfiles.put(new PipelineLocation(2L, 1), pipelineOwnedSlotProfiles);

        Assertions.assertEquals(
                Collections.singleton(worker),
                CoordinatorService.collectRunningWorkerAddresses(ownedSlotProfiles, runningJobIds));
    }

    @Test
    void testForceStopRunningJob() {
        JobInformation jobInformation =
                submitJob(
                        "CoordinatorServiceTest_testForceStopRunningJob",
                        "stream_fake_to_console.conf",
                        "test_force_stop_running_job");
        CoordinatorService coordinatorService = jobInformation.coordinatorService;

        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    JobStatus.RUNNING,
                                    coordinatorService.getJobStatus(jobInformation.jobId));
                            JobMaster jobMaster =
                                    coordinatorService.getJobMaster(jobInformation.jobId);
                            Assertions.assertNotNull(jobMaster);
                            Assertions.assertTrue(
                                    jobMaster
                                            .getRunningJobStateIMap()
                                            .containsKey(jobInformation.jobId));
                        });

        coordinatorService.stopJob(jobInformation.jobId).join();
        await().atMost(120000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    JobStatus.CANCELED,
                                    coordinatorService.getJobStatus(jobInformation.jobId));
                        });
        jobInformation.coordinatorService.clearCoordinatorService();
        jobInformation.coordinatorServiceTest.shutdown();
    }

    @Test
    void testForceStopAbnormalSavepointJob() {
        JobInformation jobInformation =
                submitJob(
                        "CoordinatorServiceTest_testForceStopAbnormalSavepointJob",
                        "stream_fake_to_console.conf",
                        "test_force_stop_abnormal_savepoint_job");
        CoordinatorService coordinatorService = jobInformation.coordinatorService;

        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    JobStatus.RUNNING,
                                    coordinatorService.getJobStatus(jobInformation.jobId));
                            JobMaster jobMaster =
                                    coordinatorService.getJobMaster(jobInformation.jobId);
                            Assertions.assertNotNull(jobMaster);
                            Assertions.assertTrue(
                                    jobMaster
                                            .getRunningJobStateIMap()
                                            .containsKey(jobInformation.jobId));
                        });

        coordinatorService
                .getJobMaster(jobInformation.jobId)
                .getPhysicalPlan()
                .updateJobState(JobStatus.DOING_SAVEPOINT);
        coordinatorService.stopJob(jobInformation.jobId).join();
        await().atMost(120000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    JobStatus.CANCELED,
                                    coordinatorService.getJobStatus(jobInformation.jobId));
                        });
        jobInformation.coordinatorService.clearCoordinatorService();
        jobInformation.coordinatorServiceTest.shutdown();
    }

    @Test
    void testCleanupPendingJobMasterMapAfterJobFailed() {
        setConfigFile("seatunnel_fixed_slots.yaml");

        JobInformation jobInformation =
                submitJob(
                        "CoordinatorServiceTest_testCleanupPendingJobMasterMapAfterJobFailed",
                        "batch_slot_not_enough.conf",
                        "test_cleanup_pending_job_master_map_after_job_failed");

        Assertions.assertTrue(
                jobInformation
                        .coordinatorService
                        .getPendingJobQueue()
                        .contains(jobInformation.jobId));

        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        jobInformation
                                                .coordinatorService
                                                .getPendingJobQueue()
                                                .contains(jobInformation.jobId)));

        jobInformation.coordinatorService.clearCoordinatorService();
        jobInformation.coordinatorServiceTest.shutdown();

        setDefaultConfigFile();
    }

    @Test
    void testCleanupRunningJobStateIMap() {
        JobInformation jobInformation =
                submitJob(
                        "CoordinatorServiceTest_testCleanupRunningJobStateIMap",
                        "batch_fake_to_console.conf",
                        "test_cleanup_running_job_state_imap");
        CoordinatorService coordinatorService = jobInformation.coordinatorService;
        IMap<Object, Object> runningJobStateIMap =
                coordinatorService.getJobMaster(jobInformation.jobId).getRunningJobStateIMap();

        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    JobStatus.RUNNING,
                                    coordinatorService.getJobStatus(jobInformation.jobId));
                            JobMaster jobMaster =
                                    coordinatorService.getJobMaster(jobInformation.jobId);
                            Assertions.assertNotNull(jobMaster);
                            Assertions.assertTrue(
                                    jobMaster
                                            .getRunningJobStateIMap()
                                            .containsKey(jobInformation.jobId));
                        });

        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    JobStatus.FINISHED,
                                    coordinatorService.getJobStatus(jobInformation.jobId));
                            JobMaster jobMaster =
                                    coordinatorService.getJobMaster(jobInformation.jobId);
                            // job master should be null
                            Assertions.assertNull(jobMaster);
                            Assertions.assertTrue(runningJobStateIMap.isEmpty());
                        });

        jobInformation.coordinatorService.clearCoordinatorService();
        jobInformation.coordinatorServiceTest.shutdown();
    }

    @Test
    void testCleanupMetricsImap() {
        JobInformation jobInformation =
                submitJob(
                        "CoordinatorServiceTest_testCleanupMetricsImap",
                        "batch_fake_to_console.conf",
                        "test_cleanup_metrics_imap");
        CoordinatorService coordinatorService = jobInformation.coordinatorService;
        MetricsSnapshotStateStore metricsSnapshotStateStore =
                coordinatorService.getMetricsSnapshotStateStore();
        await().atMost(10000, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> Assertions.assertFalse(metricsSnapshotStateStore.isEmpty()));
        await().atMost(10000, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> Assertions.assertTrue(metricsSnapshotStateStore.isEmpty()));

        jobInformation.coordinatorService.clearCoordinatorService();
        jobInformation.coordinatorServiceTest.shutdown();
    }

    @Test
    void testCleanupMetricsImapWithPartitionConfig() {
        setConfigFile("seatunnel_multiple_metrics_key.yaml");

        JobInformation jobInformation =
                submitJob(
                        "CoordinatorServiceTest_testCleanupMetricsImapWithPartitionConfig",
                        "batch_fake_to_console.conf",
                        "test_cleanup_metrics_imap_with_partition_config");
        CoordinatorService coordinatorService = jobInformation.coordinatorService;
        MetricsSnapshotStateStore metricsSnapshotStateStore =
                coordinatorService.getMetricsSnapshotStateStore();
        await().atMost(10000, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> Assertions.assertFalse(metricsSnapshotStateStore.isEmpty()));
        await().atMost(10000, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> Assertions.assertTrue(metricsSnapshotStateStore.isEmpty()));

        jobInformation.coordinatorService.clearCoordinatorService();
        jobInformation.coordinatorServiceTest.shutdown();
        setDefaultConfigFile();
    }

    @Test
    void testMetricsImapSizeWithPartitionConfig() {
        setConfigFile("seatunnel_multiple_metrics_key.yaml");

        String clusterName = TestUtils.getClusterName("testMetricsImapSizeWithPartitionConfig");
        HazelcastInstanceImpl instance1 =
                SeaTunnelServerStarter.createHazelcastInstance(clusterName);
        SeaTunnelServer server1 =
                instance1.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);

        try {
            NodeEngineImpl nodeEngine = instance1.node.getNodeEngine();
            Map<TaskLocation, SeaTunnelMetricsContext> localMap = new HashMap<>();
            for (int i = 0; i < 100; i++) {
                TaskLocation taskLocation = new TaskLocation();
                taskLocation.setTaskID(i);
                localMap.put(taskLocation, new SeaTunnelMetricsContext());
            }
            MetricsSnapshotStateStore metricsSnapshotStateStore =
                    server1.getCoordinatorService().getMetricsSnapshotStateStore();
            CompletableFuture.runAsync(
                    () -> {
                        try {
                            nodeEngine
                                    .getOperationService()
                                    .createInvocationBuilder(
                                            SeaTunnelServer.SERVICE_NAME,
                                            new ReportMetricsOperation(localMap),
                                            nodeEngine.getMasterAddress())
                                    .invoke()
                                    .get();
                        } catch (Exception e) {
                            throw new CompletionException(e);
                        }
                    });
            await().atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            10,
                                            metricsSnapshotStateStore.activePartitionKeyCount()));
            await().atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> Assertions.assertEquals(100, metricsSnapshotStateStore.size()));
        } finally {
            instance1.shutdown();
            setDefaultConfigFile();
        }
    }

    @Test
    void testCleanupPendingJobMasterMapWhenJobSubmitFutureIsExceptionally() {
        JobInformation jobInformation =
                submitJob(
                        "CoordinatorServiceTest_testCleanPendingJobMasterMap",
                        "batch_fake_to_inmemory.conf",
                        "test_clean_pending_jobmastermap");
        try {
            CoordinatorService coordinatorService = jobInformation.coordinatorService;
            await().atMost(20000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertFalse(
                                            coordinatorService
                                                    .getPendingJobQueue()
                                                    .contains(jobInformation.jobId)));
        } finally {
            jobInformation.coordinatorService.clearCoordinatorService();
            jobInformation.coordinatorServiceTest.shutdown();
        }
    }

    @Test
    @SetEnvironmentVariable(key = SKIP_CHECK_JAR, value = "true")
    void testSubmitJobOperationCanCompleteOnHazelcastOperationThread() {
        String clusterName =
                TestUtils.getClusterName(
                        "CoordinatorServiceTest_testSubmitJobOperationCanCompleteOnHazelcastOperationThread");
        HazelcastInstanceImpl instance =
                SeaTunnelServerStarter.createHazelcastInstance(clusterName);
        try {
            SeaTunnelServer server =
                    instance.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            Long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
            LogicalDag testLogicalDag =
                    TestUtils.createTestLogicalPlan(
                            "batch_fake_to_console.conf",
                            "test_submit_job_operation_can_complete",
                            jobId);

            JobImmutableInformation jobImmutableInformation =
                    new JobImmutableInformation(
                            jobId,
                            "Test",
                            instance.getSerializationService(),
                            testLogicalDag,
                            Collections.emptyList(),
                            Collections.emptyList());

            Data data = instance.getSerializationService().toData(jobImmutableInformation);

            Assertions.assertDoesNotThrow(
                    () ->
                            NodeEngineUtil.sendOperationToMasterNode(
                                            instance.node.getNodeEngine(),
                                            new SubmitJobOperation(
                                                    jobId,
                                                    data,
                                                    jobImmutableInformation.isStartWithSavePoint()))
                                    .join());

            await().atMost(60000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertNotEquals(
                                            JobStatus.PENDING,
                                            server.getCoordinatorService().getJobStatus(jobId)));
        } finally {
            instance.shutdown();
        }
    }

    @Test
    @SetEnvironmentVariable(key = SKIP_CHECK_JAR, value = "true")
    void testInterruptedPendingJobInsertionFailsSubmission() throws Exception {
        String clusterName =
                TestUtils.getClusterName(
                        "CoordinatorServiceTest_testInterruptedPendingJobInsertionFailsSubmission");
        HazelcastInstanceImpl instance =
                SeaTunnelServerStarter.createHazelcastInstance(clusterName);
        try {
            SeaTunnelServer server =
                    instance.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            CoordinatorService coordinatorService = server.getCoordinatorService();
            InterruptiblePendingJobQueue pendingJobQueue = new InterruptiblePendingJobQueue();
            ReflectionUtils.setField(coordinatorService, "pendingJobQueue", pendingJobQueue);

            long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
            LogicalDag logicalDag =
                    TestUtils.createTestLogicalPlan(
                            "batch_fake_to_console.conf",
                            "interrupted_pending_job_insertion",
                            jobId);
            JobImmutableInformation jobImmutableInformation =
                    new JobImmutableInformation(
                            jobId,
                            "Test",
                            instance.getSerializationService(),
                            logicalDag,
                            Collections.emptyList(),
                            Collections.emptyList());
            Data data = instance.getSerializationService().toData(jobImmutableInformation);

            PassiveCompletableFuture<Void> submitFuture =
                    coordinatorService.submitJob(
                            jobId, data, jobImmutableInformation.isStartWithSavePoint());
            Assertions.assertTrue(
                    pendingJobQueue.putStarted.await(20, TimeUnit.SECONDS),
                    "submission did not reach pending queue insertion");

            // The pending-queue insertion is fenced by the coordinator generation, so a step-down
            // can no longer interrupt it halfway: it either completed before the generation bump or
            // is rejected before it starts. Interrupt the inserting admission the same way the
            // step-down executor shutdown did and assert the same propagation.
            pendingJobQueue.interruptInsertion();

            await().atMost(20, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertTrue(submitFuture.isCompletedExceptionally()));
            Assertions.assertThrows(CompletionException.class, submitFuture::join);
            Assertions.assertFalse(pendingJobQueue.contains(jobId));
            Assertions.assertNotEquals(
                    JobStatus.PENDING,
                    instance.getMap(Constant.IMAP_RUNNING_JOB_STATE).get(jobId),
                    "an interrupted submission must not advance the job to PENDING");
        } finally {
            instance.shutdown();
        }
    }

    /**
     * A step-down can land between the pending-queue publication of an admission and the completion
     * of the submission response. It completes the caller-facing future exceptionally, but the
     * admission itself already succeeded, so the persisted {@code JobInfo} must survive: that
     * record is what the next active master restores the job from. Keying the rollback on the
     * submission future lost exactly that record.
     *
     * <p>Publication is fenced by the coordinator generation, so this window is produced by a
     * post-publication gate instead of by blocking inside the queue insertion, which would now also
     * block the generation transition itself.
     */
    @Test
    void testStepDownAfterPendingPublicationKeepsDurableJobInfoForRestore() throws Exception {
        String clusterName =
                TestUtils.getClusterName(
                        "CoordinatorServiceTest_testStepDownAfterPendingPublicationKeepsDurableJobInfoForRestore");
        HazelcastInstanceImpl instance =
                SeaTunnelServerStarter.createHazelcastInstance(clusterName);
        CountDownLatch published = new CountDownLatch(1);
        CountDownLatch resumeResponse = new CountDownLatch(1);
        try {
            SeaTunnelServer server =
                    instance.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            CoordinatorService coordinatorService = server.getCoordinatorService();
            await().atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertTrue(coordinatorService.isCoordinatorActive()));

            long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
            // A stream job: it must not reach a terminal state on its own, otherwise the terminal
            // zombie cleanup would remove the very record this test asserts on.
            LogicalDag logicalDag =
                    TestUtils.createTestLogicalPlan(
                            "stream_fake_to_console.conf",
                            "step_down_after_pending_publication",
                            jobId);
            JobImmutableInformation jobImmutableInformation =
                    new JobImmutableInformation(
                            jobId,
                            "Test",
                            instance.getSerializationService(),
                            logicalDag,
                            Collections.emptyList(),
                            Collections.emptyList());
            Data data = instance.getSerializationService().toData(jobImmutableInformation);

            CoordinatorService.admissionPostPublicationGate =
                    pausedJobId -> {
                        published.countDown();
                        // clearCoordinatorService() interrupts this executor through
                        // shutdownNow(). Keep the admission pinned across those interrupts so the
                        // response is still pending when the step-down runs.
                        boolean interrupted = false;
                        while (true) {
                            try {
                                Assertions.assertTrue(
                                        resumeResponse.await(60, TimeUnit.SECONDS),
                                        "the test must resume the pinned response");
                                break;
                            } catch (InterruptedException e) {
                                interrupted = true;
                            }
                        }
                        if (interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    };

            PassiveCompletableFuture<Void> submitFuture =
                    coordinatorService.submitJob(
                            jobId, data, jobImmutableInformation.isStartWithSavePoint());
            Assertions.assertTrue(
                    published.await(60, TimeUnit.SECONDS),
                    "the submission must publish its JobMaster");

            JobMaster publishedMaster = coordinatorService.getJobMaster(jobId);
            Assertions.assertNotNull(
                    publishedMaster,
                    "the published JobMaster must be visible while the response is still pending");

            // Step down while the admission is between publication and response completion.
            coordinatorService.clearCoordinatorService();

            await().atMost(20, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            submitFuture.isCompletedExceptionally(),
                                            "the step-down must fail the pending submission response"));
            Assertions.assertTrue(
                    instance.getMap(Constant.IMAP_RUNNING_JOB_INFO).containsKey(jobId),
                    "a step-down after the pending publication must keep the persisted job info, "
                            + "it is the record the next active master restores the job from");

            // Let the stale admission finish its bookkeeping: it must drop only the local queue
            // entry of the generation that stepped down.
            resumeResponse.countDown();

            // The next activation on this node must discover and restore the job from that record.
            await().atMost(60, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                JobMaster restoredMaster = coordinatorService.getJobMaster(jobId);
                                Assertions.assertNotNull(
                                        restoredMaster,
                                        "the next active master must restore the job from the "
                                                + "persisted job info");
                                Assertions.assertNotSame(
                                        publishedMaster,
                                        restoredMaster,
                                        "the restored job must be driven by a new JobMaster, not "
                                                + "by the one created by the stepped-down "
                                                + "coordinator");
                            });
        } finally {
            CoordinatorService.admissionPostPublicationGate = null;
            resumeResponse.countDown();
            Thread.interrupted();
            instance.shutdown();
        }
    }

    /**
     * A step-down can land after an admission persisted its {@code JobInfo} and initialized its
     * {@code JobMaster}, but before the coordinator-generation check publishes that master. The
     * next active master restores the job from that very record while the stale admission is still
     * running; the stale generation must then not delete the successor's recovery point.
     */
    @Test
    void testStepDownAfterInitBeforePublicationKeepsDurableJobInfoForRestore() throws Exception {
        String clusterName =
                TestUtils.getClusterName(
                        "CoordinatorServiceTest_testStepDownAfterInitBeforePublicationKeepsDurableJobInfoForRestore");
        HazelcastInstanceImpl instance =
                SeaTunnelServerStarter.createHazelcastInstance(clusterName);
        CountDownLatch admissionParked = new CountDownLatch(1);
        CountDownLatch resumeAdmission = new CountDownLatch(1);
        try {
            SeaTunnelServer server =
                    instance.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            CoordinatorService coordinatorService = server.getCoordinatorService();
            await().atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertTrue(coordinatorService.isCoordinatorActive()));

            long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
            // A stream job: it must not reach a terminal state on its own, otherwise the terminal
            // zombie cleanup would remove the very record this test asserts on.
            LogicalDag logicalDag =
                    TestUtils.createTestLogicalPlan(
                            "stream_fake_to_console.conf",
                            "step_down_after_init_before_publication",
                            jobId);
            JobImmutableInformation jobImmutableInformation =
                    new JobImmutableInformation(
                            jobId,
                            "Test",
                            instance.getSerializationService(),
                            logicalDag,
                            Collections.emptyList(),
                            Collections.emptyList());
            Data data = instance.getSerializationService().toData(jobImmutableInformation);

            CoordinatorService.admissionPauseGate =
                    pausedJobId -> {
                        admissionParked.countDown();
                        // clearCoordinatorService() interrupts this executor through shutdownNow().
                        // Keep the admission pinned across that interrupt so the stale cleanup runs
                        // after the successor restored the job, not during the step-down.
                        boolean interrupted = false;
                        while (true) {
                            try {
                                Assertions.assertTrue(
                                        resumeAdmission.await(60, TimeUnit.SECONDS),
                                        "the test must resume the pinned admission");
                                break;
                            } catch (InterruptedException e) {
                                interrupted = true;
                            }
                        }
                        if (interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    };

            PassiveCompletableFuture<Void> submitFuture =
                    coordinatorService.submitJob(
                            jobId, data, jobImmutableInformation.isStartWithSavePoint());
            Assertions.assertTrue(
                    admissionParked.await(60, TimeUnit.SECONDS),
                    "the admission must reach the post-init, pre-publication window");
            Assertions.assertTrue(
                    instance.getMap(Constant.IMAP_RUNNING_JOB_INFO).containsKey(jobId),
                    "the admission must persist its job info before the publication window");
            Assertions.assertNull(
                    coordinatorService.getJobMaster(jobId),
                    "the admission must not be published while it is pinned before the generation"
                            + " check");

            // Step down while the stale admission is still pinned, then let the next activation
            // restore the job from the persisted record.
            coordinatorService.clearCoordinatorService();
            await().atMost(60, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertNotNull(
                                            coordinatorService.getJobMaster(jobId),
                                            "the next active master must restore the job from the"
                                                    + " persisted job info"));
            JobMaster restoredMaster = coordinatorService.getJobMaster(jobId);

            // Resume the stale admission: it must detect the lost generation, fail the submission
            // and keep the durable record the successor is now running from.
            resumeAdmission.countDown();
            await().atMost(20, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            submitFuture.isCompletedExceptionally(),
                                            "the stale generation must fail the submission"));
            Assertions.assertTrue(
                    instance.getMap(Constant.IMAP_RUNNING_JOB_INFO).containsKey(jobId),
                    "a stale generation must not roll back takeover-visible durable metadata, it"
                            + " is the record the active master restores the job from");
            Assertions.assertSame(
                    restoredMaster,
                    coordinatorService.getJobMaster(jobId),
                    "the successor's restored JobMaster must survive the stale rollback");

            // The recovery point must stay stable after the stale rollback: the successor's
            // JobMaster and the durable record it was restored from are both still there.
            await().during(3, TimeUnit.SECONDS)
                    .atMost(6, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        instance.getMap(Constant.IMAP_RUNNING_JOB_INFO)
                                                .containsKey(jobId),
                                        "the durable job info must stay available for the next"
                                                + " active master");
                                Assertions.assertSame(
                                        restoredMaster,
                                        coordinatorService.getJobMaster(jobId),
                                        "the successor's JobMaster must stay in charge");
                            });
        } finally {
            CoordinatorService.admissionPauseGate = null;
            resumeAdmission.countDown();
            Thread.interrupted();
            instance.shutdown();
        }
    }

    /**
     * A step-down can land after an admission read the still-current coordinator generation but
     * before it inserted its {@code PendingJobInfo}. The next activation restores the job from its
     * persisted {@code JobInfo} and inserts a fresh entry for the same job id, so a stale admission
     * that resumes later must not insert: {@code PeekBlockingQueue.put} replaces the job id index
     * unconditionally, which would overwrite the restored entry's queue index and hide the
     * successor's JobMaster from {@code getJobMaster()}.
     */
    @Test
    void testStaleAdmissionCannotPublishAfterSuccessorRestored() throws Exception {
        String clusterName =
                TestUtils.getClusterName(
                        "CoordinatorServiceTest_testStaleAdmissionCannotPublishAfterSuccessorRestored");
        HazelcastInstanceImpl instance =
                SeaTunnelServerStarter.createHazelcastInstance(clusterName);
        CountDownLatch publicationParked = new CountDownLatch(1);
        CountDownLatch resumePublication = new CountDownLatch(1);
        try {
            SeaTunnelServer server =
                    instance.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            CoordinatorService coordinatorService = server.getCoordinatorService();
            await().atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertTrue(coordinatorService.isCoordinatorActive()));
            RecordingPendingJobQueue pendingJobQueue = new RecordingPendingJobQueue();
            ReflectionUtils.setField(coordinatorService, "pendingJobQueue", pendingJobQueue);

            long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
            // A stream job: it must not reach a terminal state on its own, otherwise the terminal
            // zombie cleanup would remove the very record this test asserts on.
            LogicalDag logicalDag =
                    TestUtils.createTestLogicalPlan(
                            "stream_fake_to_console.conf",
                            "stale_publication_after_successor_restore",
                            jobId);
            JobImmutableInformation jobImmutableInformation =
                    new JobImmutableInformation(
                            jobId,
                            "Test",
                            instance.getSerializationService(),
                            logicalDag,
                            Collections.emptyList(),
                            Collections.emptyList());
            Data data = instance.getSerializationService().toData(jobImmutableInformation);

            CoordinatorService.admissionPublicationGate =
                    pausedJobId -> {
                        publicationParked.countDown();
                        // clearCoordinatorService() interrupts this executor through
                        // shutdownNow(). Keep the admission pinned across those interrupts so the
                        // step-down and the successor restore complete before it resumes.
                        boolean interrupted = false;
                        while (true) {
                            try {
                                Assertions.assertTrue(
                                        resumePublication.await(60, TimeUnit.SECONDS),
                                        "the test must resume the stale publication");
                                break;
                            } catch (InterruptedException e) {
                                interrupted = true;
                            }
                        }
                        if (interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    };

            PassiveCompletableFuture<Void> submitFuture =
                    coordinatorService.submitJob(
                            jobId, data, jobImmutableInformation.isStartWithSavePoint());
            Assertions.assertTrue(
                    publicationParked.await(60, TimeUnit.SECONDS),
                    "the admission must reach the publication window after reading a still-current"
                            + " generation");
            Assertions.assertEquals(
                    0,
                    pendingJobQueue.publicationAttempts(jobId),
                    "the pinned admission must not have inserted into the pending queue");
            Assertions.assertNull(
                    coordinatorService.getJobMaster(jobId),
                    "the pinned admission must not be visible through getJobMaster");

            // Step down while the stale admission is pinned, then let the next activation restore
            // the job from the persisted record and publish its own pending entry.
            coordinatorService.clearCoordinatorService();
            await().atMost(60, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertNotNull(
                                            coordinatorService.getJobMaster(jobId),
                                            "the next active master must restore the job from the"
                                                    + " persisted job info"));
            JobMaster restoredMaster = coordinatorService.getJobMaster(jobId);
            int successorPublications = pendingJobQueue.publicationAttempts(jobId);
            Assertions.assertTrue(
                    successorPublications >= 1,
                    "the successor restore must have published its own pending entry");

            // Resume the stale admission: it read a still-current generation before the step-down,
            // so only the re-read under the coordinator-generation fence stops it from overwriting
            // the successor's queue index.
            resumePublication.countDown();
            await().during(2, TimeUnit.SECONDS)
                    .atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        successorPublications,
                                        pendingJobQueue.publicationAttempts(jobId),
                                        "the stale generation must not publish into the"
                                                + " successor's pending queue");
                                Assertions.assertSame(
                                        restoredMaster,
                                        coordinatorService.getJobMaster(jobId),
                                        "the successor must stay the visible job owner");
                            });
            Assertions.assertTrue(
                    submitFuture.isCompletedExceptionally(),
                    "the stale admission must fail its submission response");
            Assertions.assertTrue(
                    instance.getMap(Constant.IMAP_RUNNING_JOB_INFO).containsKey(jobId),
                    "the stale generation must keep the durable job info the successor restores"
                            + " from");
        } finally {
            CoordinatorService.admissionPublicationGate = null;
            resumePublication.countDown();
            Thread.interrupted();
            instance.shutdown();
        }
    }

    /**
     * The new master accepts submissions before its post-switch restore finishes, so a client retry
     * of a job id whose JobMaster the restore has not published yet finds no running job and a free
     * claim. Without the deferral the retry is admitted, the restore then builds a second JobMaster
     * for the same id, and both state machines drive the job. The admission has to wait for the
     * restore without blocking a coordinator thread, and then defer to the restored JobMaster
     * instead of admitting the job again.
     */
    @Test
    void testSubmissionDuringMasterSwitchRestoreDefersToRestoredJob() throws Exception {
        String clusterName =
                TestUtils.getClusterName(
                        "CoordinatorServiceTest_testSubmissionDuringMasterSwitchRestoreDefersToRestoredJob");
        HazelcastInstanceImpl instance = createHazelcastInstanceOnFreePort(clusterName);
        CountDownLatch restoreLatch = new CountDownLatch(1);
        try {
            SeaTunnelServer server =
                    instance.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            CoordinatorService coordinatorService = server.getCoordinatorService();
            await().atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertTrue(coordinatorService.isCoordinatorActive()));
            RecordingPendingJobQueue pendingJobQueue = new RecordingPendingJobQueue();
            ReflectionUtils.setField(coordinatorService, "pendingJobQueue", pendingJobQueue);

            long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
            // A stream job: it must not reach a terminal state on its own, otherwise the terminal
            // zombie cleanup would remove the durable record this test relies on.
            LogicalDag logicalDag =
                    TestUtils.createTestLogicalPlan(
                            "stream_fake_to_console.conf", "submission_during_restore", jobId);
            JobImmutableInformation jobImmutableInformation =
                    new JobImmutableInformation(
                            jobId,
                            "Test",
                            instance.getSerializationService(),
                            logicalDag,
                            Collections.emptyList(),
                            Collections.emptyList());
            Data data = instance.getSerializationService().toData(jobImmutableInformation);

            // The first submission is admitted and published normally; it leaves behind the
            // durable JobInfo the next active master restores the job from.
            coordinatorService.submitJob(
                    jobId, data, jobImmutableInformation.isStartWithSavePoint());
            await().atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertNotNull(coordinatorService.getJobMaster(jobId)));
            JobMaster restoredMaster = coordinatorService.getJobMaster(jobId);
            int publicationsBeforeRetry = pendingJobQueue.publicationAttempts(jobId);

            // Simulate the new master right after the switch: the durable record exists, the
            // JobMaster is not visible yet and the restore is still running.
            Field mapField = CoordinatorService.class.getDeclaredField("runningJobMasterMap");
            mapField.setAccessible(true);
            @SuppressWarnings("unchecked")
            Map<Long, JobMaster> runningJobMasterMap =
                    (Map<Long, JobMaster>) mapField.get(coordinatorService);
            runningJobMasterMap.remove(jobId);
            pendingJobQueue.removeById(jobId);
            Assertions.assertNull(coordinatorService.getJobMaster(jobId));
            Assertions.assertTrue(
                    instance.getMap(Constant.IMAP_RUNNING_JOB_INFO).containsKey(jobId));

            CompletableFuture<Void> delayedRestore =
                    CompletableFuture.runAsync(
                            () -> {
                                try {
                                    restoreLatch.await(60, TimeUnit.SECONDS);
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                }
                            });
            Field futureField =
                    CoordinatorService.class.getDeclaredField(
                            "restoreAllJobFromMasterNodeSwitchFuture");
            futureField.setAccessible(true);
            futureField.set(coordinatorService, new PassiveCompletableFuture<>(delayedRestore));

            // The retry must neither be admitted nor publish a JobMaster while the restore runs.
            PassiveCompletableFuture<Void> retryFuture =
                    coordinatorService.submitJob(jobId, data, false);
            await().during(2, TimeUnit.SECONDS)
                    .atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertFalse(
                                        retryFuture.isDone(),
                                        "the retry must wait for the restore");
                                Assertions.assertEquals(
                                        publicationsBeforeRetry,
                                        pendingJobQueue.publicationAttempts(jobId),
                                        "the retry must not publish a JobMaster while the restore"
                                                + " is running");
                                Assertions.assertNull(
                                        coordinatorService.getJobMaster(jobId),
                                        "the retry must not become visible before the restore");
                            });

            // The restore makes the job's JobMaster visible and finishes: the retry defers to it
            // and resolves like a submission of a job that is already running.
            runningJobMasterMap.put(jobId, restoredMaster);
            restoreLatch.countDown();
            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(retryFuture.isDone());
                                Assertions.assertFalse(
                                        retryFuture.isCompletedExceptionally(),
                                        "the retry must resolve normally once the restored"
                                                + " JobMaster is visible");
                                Assertions.assertEquals(
                                        publicationsBeforeRetry,
                                        pendingJobQueue.publicationAttempts(jobId),
                                        "the retry must not publish a second JobMaster after the"
                                                + " restore");
                                Assertions.assertSame(
                                        restoredMaster,
                                        coordinatorService.getJobMaster(jobId),
                                        "the restored JobMaster must stay the only owner");
                            });
            Field claimsField = CoordinatorService.class.getDeclaredField("submittingJobFutures");
            claimsField.setAccessible(true);
            @SuppressWarnings("unchecked")
            Map<Long, CompletableFuture<Void>> submittingJobFutures =
                    (Map<Long, CompletableFuture<Void>>) claimsField.get(coordinatorService);
            Assertions.assertFalse(
                    submittingJobFutures.containsKey(jobId), "the claim must be released");
        } finally {
            restoreLatch.countDown();
            instance.shutdown();
        }
    }

    @Test
    void testGetPendingJobInfo() {
        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        CoordinatorService coordinatorService = newMockCoordinatorService(server);
        try {
            Long jobId = 70001L;
            JobHistoryService jobHistoryService = Mockito.mock(JobHistoryService.class);
            ReflectionUtils.setField(coordinatorService, "jobHistoryService", jobHistoryService);
            Mockito.when(jobHistoryService.getJobDAGInfo(jobId)).thenReturn(null);

            JobDAGInfo pendingJobDAGInfo = new JobDAGInfo();
            pendingJobDAGInfo.setJobId(jobId);
            JobMaster jobMaster =
                    enqueueMockPendingJob(coordinatorService, jobId, new CountDownLatch(1));
            Mockito.when(jobMaster.getJobDAGInfo()).thenReturn(pendingJobDAGInfo);

            Assertions.assertTrue(coordinatorService.getPendingJobQueue().contains(jobId));

            JobDAGInfo jobDAGInfo =
                    Assertions.assertDoesNotThrow(() -> coordinatorService.getJobInfo(jobId));
            Assertions.assertSame(pendingJobDAGInfo, jobDAGInfo);
            Assertions.assertEquals(jobId, jobDAGInfo.getJobId());
        } finally {
            coordinatorService.shutdown();
        }
    }

    @Test
    void testGetJobInfoFallsBackToRunningJobInfo() throws Exception {
        JobInformation jobInformation =
                submitJob(
                        "CoordinatorServiceTest_testGetJobInfoFallsBackToRunningJobInfo",
                        "batch_fake_to_console.conf",
                        "test_get_job_info_running_job_info_fallback");

        CoordinatorService coordinatorService = jobInformation.coordinatorService;
        Long jobId = jobInformation.jobId;

        coordinatorService.getPendingJobQueue().removeById(jobId);
        getRunningJobMasterMap(coordinatorService).remove(jobId);

        JobDAGInfo jobDAGInfo =
                Assertions.assertDoesNotThrow(() -> coordinatorService.getJobInfo(jobId));
        Assertions.assertEquals(jobId, jobDAGInfo.getJobId());

        jobInformation.coordinatorServiceTest.shutdown();
    }

    private void setDefaultConfigFile() {
        setConfigFile("seatunnel.yaml");
    }

    private void setConfigFile(String fileName) {
        String rootModuleDir = "seatunnel-engine";
        Path path = Paths.get(System.getProperty("user.dir"));
        while (!path.endsWith(Paths.get(rootModuleDir))) {
            path = path.getParent();
        }
        String rootPath = path.getParent().toString();
        System.setProperty(
                "seatunnel.config",
                rootPath
                        + "/seatunnel-engine/seatunnel-engine-server/src/test/resources/"
                        + fileName);
    }

    private JobInformation submitJob(String testClassName, String jobConfigFile, String jobName) {
        HazelcastInstanceImpl coordinatorServiceTest =
                SeaTunnelServerStarter.createHazelcastInstance(
                        TestUtils.getClusterName(testClassName));
        SeaTunnelServer server1 =
                coordinatorServiceTest
                        .node
                        .getNodeEngine()
                        .getService(SeaTunnelServer.SERVICE_NAME);
        CoordinatorService coordinatorService = server1.getCoordinatorService();
        Assertions.assertTrue(coordinatorService.isCoordinatorActive());

        Long jobId =
                coordinatorServiceTest
                        .getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME)
                        .newId();
        LogicalDag testLogicalDag = TestUtils.createTestLogicalPlan(jobConfigFile, jobName, jobId);

        JobImmutableInformation jobImmutableInformation =
                new JobImmutableInformation(
                        jobId,
                        "Test",
                        coordinatorServiceTest.getSerializationService(),
                        testLogicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());

        Data data =
                coordinatorServiceTest.getSerializationService().toData(jobImmutableInformation);

        coordinatorService
                .submitJob(jobId, data, jobImmutableInformation.isStartWithSavePoint())
                .join();
        return new JobInformation(coordinatorServiceTest, coordinatorService, jobId);
    }

    @SuppressWarnings("unchecked")
    private Map<Long, JobMaster> getRunningJobMasterMap(CoordinatorService coordinatorService)
            throws Exception {
        Field field = CoordinatorService.class.getDeclaredField("runningJobMasterMap");
        field.setAccessible(true);
        return (Map<Long, JobMaster>) field.get(coordinatorService);
    }

    private void invokeRestoreJobFromMasterActiveSwitch(
            CoordinatorService coordinatorService, long jobId, JobInfo jobInfo) throws Exception {
        Method method =
                CoordinatorService.class.getDeclaredMethod(
                        "restoreJobFromMasterActiveSwitch", Long.class, JobInfo.class);
        method.setAccessible(true);
        method.invoke(coordinatorService, jobId, jobInfo);
    }

    private void invokeCheckNewActiveMaster(CoordinatorService coordinatorService)
            throws Exception {
        Method method = CoordinatorService.class.getDeclaredMethod("checkNewActiveMaster");
        method.setAccessible(true);
        method.invoke(coordinatorService);
    }

    private void invokeClearCoordinatorService(CoordinatorService coordinatorService)
            throws Exception {
        Method method = CoordinatorService.class.getDeclaredMethod("clearCoordinatorService");
        method.setAccessible(true);
        method.invoke(coordinatorService);
    }

    @Test
    public void testClearCoordinatorService() {
        JobInformation jobInformation =
                submitJob(
                        "CoordinatorServiceTest_testClearCoordinatorService",
                        "stream_fake_to_console.conf",
                        "test_clear_coordinator_service");

        CoordinatorService coordinatorService = jobInformation.coordinatorService;
        Long jobId = jobInformation.jobId;
        HazelcastInstanceImpl coordinatorServiceTest = jobInformation.coordinatorServiceTest;

        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, coordinatorService.getJobStatus(jobId)));

        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        Thread.getAllStackTraces().keySet().stream()
                                                .anyMatch(
                                                        thread ->
                                                                thread.getName()
                                                                        .startsWith(
                                                                                "pending-job-schedule-runner"))));

        int scheduleRunnerThreadCount =
                (int)
                        Thread.getAllStackTraces().keySet().stream()
                                .filter(
                                        thread ->
                                                thread.getName()
                                                        .startsWith("pending-job-schedule-runner"))
                                .count();
        Assertions.assertTrue(scheduleRunnerThreadCount > 0);

        coordinatorService.clearCoordinatorService();

        // because runningJobMasterMap is empty, and we have no JobHistoryServer, so return
        // UNKNOWABLE.
        Assertions.assertEquals(JobStatus.UNKNOWABLE, coordinatorService.getJobStatus(jobId));
        coordinatorServiceTest.shutdown();

        Assertions.assertEquals(
                scheduleRunnerThreadCount - 1,
                Thread.getAllStackTraces().keySet().stream()
                        .filter(
                                thread ->
                                        thread.getName().startsWith("pending-job-schedule-runner"))
                        .count());
    }

    @Test
    void testUpdateTaskExecutionStateRetriesUntilRestoreComplete() throws Exception {
        CountDownLatch restoreLatch = new CountDownLatch(1);

        JobInformation jobInformation =
                submitJob(
                        "CoordinatorServiceTest_testUpdateTaskExecutionStateRetriesUntilRestoreComplete",
                        "batch_fake_to_console.conf",
                        "test_update_task_execution_state_retries_until_restore_complete");
        CoordinatorService coordinatorService = jobInformation.coordinatorService;
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        coordinatorService.getJobStatus(jobInformation.jobId)));
        JobMaster jobMaster = coordinatorService.getJobMaster(jobInformation.jobId);

        Field mapField = CoordinatorService.class.getDeclaredField("runningJobMasterMap");
        mapField.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<Long, JobMaster> runningJobMasterMap =
                (Map<Long, JobMaster>) mapField.get(coordinatorService);
        runningJobMasterMap.remove(jobInformation.jobId);

        CompletableFuture<Void> delayedFuture =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                restoreLatch.await(10, TimeUnit.SECONDS);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        });

        PassiveCompletableFuture<Void> delayedPassiveFuture =
                new PassiveCompletableFuture<>(new CompletableFuture<>(delayedFuture));

        Field futureField =
                CoordinatorService.class.getDeclaredField(
                        "restoreAllJobFromMasterNodeSwitchFuture");
        futureField.setAccessible(true);
        futureField.set(coordinatorService, delayedPassiveFuture);

        ExecutorService restoreExecutor = Executors.newSingleThreadExecutor();
        try {
            restoreExecutor.submit(
                    () -> {
                        try {
                            Thread.sleep(1000);
                            runningJobMasterMap.put(jobInformation.jobId, jobMaster);
                            restoreLatch.countDown();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    });

            TaskGroupLocation taskGroupLocation =
                    jobMaster
                            .getPhysicalPlan()
                            .getPipelineList()
                            .get(0)
                            .getPhysicalVertexList()
                            .get(0)
                            .getTaskGroupLocation();
            TaskExecutionState taskExecutionState =
                    new TaskExecutionState(taskGroupLocation, ExecutionState.FAILED);

            await().atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertDoesNotThrow(
                                            () ->
                                                    coordinatorService.updateTaskExecutionState(
                                                            taskExecutionState)));
        } finally {
            restoreExecutor.shutdownNow();
            jobInformation.coordinatorServiceTest.shutdown();
        }
    }

    @Test
    void testUpdateTaskExecutionStateThrowsWhenJobNotFound() {
        JobInformation jobInformation =
                submitJob(
                        "CoordinatorServiceTest_testUpdateTaskExecutionStateThrowsWhenJobNotFound",
                        "batch_fake_to_console.conf",
                        "test_update_task_execution_state_throws_when_job_not_found");
        CoordinatorService coordinatorService = jobInformation.coordinatorService;

        try {
            TaskGroupLocation fakeLocation = new TaskGroupLocation(99999L, 0, 0);
            TaskExecutionState taskExecutionState =
                    new TaskExecutionState(fakeLocation, ExecutionState.FAILED);

            Assertions.assertThrows(
                    JobNotFoundException.class,
                    () -> coordinatorService.updateTaskExecutionState(taskExecutionState));
        } finally {
            jobInformation.coordinatorServiceTest.shutdown();
        }
    }

    @Test
    void testUpdateTaskExecutionStateWhenRestoreFailed() throws Exception {
        JobInformation jobInformation =
                submitJob(
                        "CoordinatorServiceTest_testUpdateTaskExecutionStateWhenRestoreFailed",
                        "batch_fake_to_console.conf",
                        "test_update_task_execution_state_when_restore_failed");
        CoordinatorService coordinatorService = jobInformation.coordinatorService;
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        coordinatorService.getJobStatus(jobInformation.jobId)));

        try {
            Field mapField = CoordinatorService.class.getDeclaredField("runningJobMasterMap");
            mapField.setAccessible(true);
            @SuppressWarnings("unchecked")
            Map<Long, JobMaster> runningJobMasterMap =
                    (Map<Long, JobMaster>) mapField.get(coordinatorService);
            runningJobMasterMap.remove(jobInformation.jobId);

            CompletableFuture<Void> failedFuture = new CompletableFuture<>();
            failedFuture.completeExceptionally(new SeaTunnelEngineException("Restore failed"));
            PassiveCompletableFuture<Void> failedPassiveFuture =
                    new PassiveCompletableFuture<>(failedFuture);

            Field futureField =
                    CoordinatorService.class.getDeclaredField(
                            "restoreAllJobFromMasterNodeSwitchFuture");
            futureField.setAccessible(true);
            futureField.set(coordinatorService, failedPassiveFuture);

            TaskGroupLocation fakeLocation = new TaskGroupLocation(jobInformation.jobId, 0, 0);
            TaskExecutionState taskExecutionState =
                    new TaskExecutionState(fakeLocation, ExecutionState.FAILED);

            Assertions.assertThrows(
                    JobNotFoundException.class,
                    () -> coordinatorService.updateTaskExecutionState(taskExecutionState));
        } finally {
            jobInformation.coordinatorServiceTest.shutdown();
        }
    }

    @Test
    void testUpdateTaskExecutionStateWhenJobRemovedDuringRestore() throws Exception {
        JobInformation jobInformation =
                submitJob(
                        "CoordinatorServiceTest_testUpdateTaskExecutionStateWhenJobRemovedDuringRestore",
                        "batch_fake_to_console.conf",
                        "test_update_task_execution_state_job_removed_during_restore");
        CoordinatorService coordinatorService = jobInformation.coordinatorService;
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        coordinatorService.getJobStatus(jobInformation.jobId)));

        try {
            Field mapField = CoordinatorService.class.getDeclaredField("runningJobMasterMap");
            mapField.setAccessible(true);
            @SuppressWarnings("unchecked")
            Map<Long, JobMaster> runningJobMasterMap =
                    (Map<Long, JobMaster>) mapField.get(coordinatorService);

            Long jobId = jobInformation.jobId;
            runningJobMasterMap.remove(jobId);

            CompletableFuture<Void> completedFuture = CompletableFuture.completedFuture(null);
            PassiveCompletableFuture<Void> completedPassiveFuture =
                    new PassiveCompletableFuture<>(completedFuture);

            Field futureField =
                    CoordinatorService.class.getDeclaredField(
                            "restoreAllJobFromMasterNodeSwitchFuture");
            futureField.setAccessible(true);
            futureField.set(coordinatorService, completedPassiveFuture);

            TaskGroupLocation fakeLocation = new TaskGroupLocation(jobId, 0, 0);
            TaskExecutionState taskExecutionState =
                    new TaskExecutionState(fakeLocation, ExecutionState.FAILED);

            Assertions.assertThrows(
                    JobNotFoundException.class,
                    () -> coordinatorService.updateTaskExecutionState(taskExecutionState));
        } finally {
            jobInformation.coordinatorServiceTest.shutdown();
        }
    }

    @Test
    void testRestoreUsesProvidedJobInfoInitializationTimestamp() throws Exception {
        HazelcastInstanceImpl instance =
                createHazelcastInstanceWithJoinPortTryCount(
                        TestUtils.getClusterName(
                                "CoordinatorServiceTest_testRestoreUsesProvidedJobInfoInitializationTimestamp"),
                        1);
        try {
            SeaTunnelServer server =
                    instance.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            CoordinatorService coordinatorService = server.getCoordinatorService();
            await().atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertTrue(coordinatorService.isCoordinatorActive()));

            Long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
            long initializationTimestamp = 100L;
            LogicalDag logicalDag =
                    TestUtils.createTestLogicalPlan(
                            "stream_fake_to_console.conf",
                            "restore-job-info-initialization-timestamp-test",
                            jobId);
            JobImmutableInformation jobImmutableInformation =
                    new JobImmutableInformation(
                            jobId,
                            "Test",
                            instance.getSerializationService(),
                            logicalDag,
                            Collections.emptyList(),
                            Collections.emptyList());
            JobInfo jobInfo =
                    new JobInfo(
                            initializationTimestamp,
                            instance.getSerializationService().toData(jobImmutableInformation));

            IMap<Long, JobInfo> runningJobInfoIMap =
                    instance.getMap(Constant.IMAP_RUNNING_JOB_INFO);
            IMap<Object, Object> runningJobStateIMap =
                    instance.getMap(Constant.IMAP_RUNNING_JOB_STATE);
            IMap<Object, Long[]> runningJobStateTimestampsIMap =
                    instance.getMap(Constant.IMAP_STATE_TIMESTAMPS);
            runningJobInfoIMap.put(jobId, jobInfo);
            runningJobStateIMap.put(jobId, JobStatus.RUNNING);

            IMap<Long, JobInfo> spiedRunningJobInfoIMap = Mockito.spy(runningJobInfoIMap);
            doThrow(new RetryableHazelcastException("loading"))
                    .when(spiedRunningJobInfoIMap)
                    .get(jobId);
            ReflectionUtils.setField(
                    coordinatorService, "runningJobInfoIMap", spiedRunningJobInfoIMap);
            try {
                invokeRestoreJobFromMasterActiveSwitch(coordinatorService, jobId, jobInfo);
            } finally {
                ReflectionUtils.setField(
                        coordinatorService, "runningJobInfoIMap", runningJobInfoIMap);
            }

            await().atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            coordinatorService.getPendingJobQueue().contains(jobId)
                                                    || getRunningJobMasterMap(coordinatorService)
                                                            .containsKey(jobId)));
            Long[] jobStateTimestamps = runningJobStateTimestampsIMap.get(jobId);
            Assertions.assertNotNull(jobStateTimestamps);
            Assertions.assertEquals(
                    initializationTimestamp, jobStateTimestamps[JobStatus.INITIALIZING.ordinal()]);
        } finally {
            instance.shutdown();
        }
    }

    @Test
    void testInterruptedPendingJobInsertionDuringRestoreFailsRestore() throws Exception {
        HazelcastInstanceImpl instance =
                createHazelcastInstanceWithJoinPortTryCount(
                        TestUtils.getClusterName(
                                "CoordinatorServiceTest_testInterruptedPendingJobInsertionDuringRestore"),
                        1);
        try {
            SeaTunnelServer server =
                    instance.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            CoordinatorService coordinatorService = server.getCoordinatorService();
            await().atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertTrue(coordinatorService.isCoordinatorActive()));

            long jobId = instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
            LogicalDag logicalDag =
                    TestUtils.createTestLogicalPlan(
                            "stream_fake_to_console.conf", "interrupted_restore", jobId);
            JobImmutableInformation jobImmutableInformation =
                    new JobImmutableInformation(
                            jobId,
                            "Test",
                            instance.getSerializationService(),
                            logicalDag,
                            Collections.emptyList(),
                            Collections.emptyList());
            JobInfo jobInfo =
                    new JobInfo(
                            100L,
                            instance.getSerializationService().toData(jobImmutableInformation));
            IMap<Object, Object> runningJobStateIMap =
                    instance.getMap(Constant.IMAP_RUNNING_JOB_STATE);
            runningJobStateIMap.put(jobId, JobStatus.RUNNING);
            ReflectionUtils.setField(
                    coordinatorService, "pendingJobQueue", new AlwaysInterruptedPendingJobQueue());

            InvocationTargetException invocationException =
                    Assertions.assertThrows(
                            InvocationTargetException.class,
                            () ->
                                    invokeRestoreJobFromMasterActiveSwitch(
                                            coordinatorService, jobId, jobInfo));
            Assertions.assertInstanceOf(
                    SeaTunnelEngineException.class, invocationException.getCause());
            Assertions.assertInstanceOf(
                    InterruptedException.class, invocationException.getCause().getCause());
            Assertions.assertFalse(coordinatorService.getPendingJobQueue().contains(jobId));
            Assertions.assertNotEquals(JobStatus.PENDING, runningJobStateIMap.get(jobId));
        } finally {
            Thread.interrupted();
            instance.shutdown();
        }
    }

    @Test
    @Disabled("Disabled because we can't know when the master node switches in the unit tests")
    void testJobRestoreWhenMasterNodeSwitch() {
        HazelcastInstanceImpl instance1 =
                SeaTunnelServerStarter.createHazelcastInstance(
                        TestUtils.getClusterName(
                                "CoordinatorServiceTest_testJobRestoreWhenMasterNodeSwitch"));
        HazelcastInstanceImpl instance2 =
                SeaTunnelServerStarter.createHazelcastInstance(
                        TestUtils.getClusterName(
                                "CoordinatorServiceTest_testJobRestoreWhenMasterNodeSwitch"));

        SeaTunnelServer server1 =
                instance1.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        SeaTunnelServer server2 =
                instance2.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);

        CoordinatorService coordinatorService = server1.getCoordinatorService();
        Assertions.assertTrue(coordinatorService.isCoordinatorActive());

        Long jobId = instance1.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        LogicalDag testLogicalDag =
                TestUtils.createTestLogicalPlan(
                        "stream_fakesource_to_file.conf",
                        "testJobRestoreWhenMasterNodeSwitch",
                        jobId);

        JobImmutableInformation jobImmutableInformation =
                new JobImmutableInformation(
                        jobId,
                        "Test",
                        instance1.getSerializationService(),
                        testLogicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());

        Data data = instance1.getSerializationService().toData(jobImmutableInformation);

        coordinatorService
                .submitJob(jobId, data, jobImmutableInformation.isStartWithSavePoint())
                .join();

        // waiting for job status turn to running
        await().atMost(20000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, coordinatorService.getJobStatus(jobId)));

        // test master node shutdown
        instance1.shutdown();
        await().atMost(20000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            try {
                                Assertions.assertTrue(server2.isMasterNode());
                                Assertions.assertTrue(
                                        server2.getCoordinatorService().isCoordinatorActive());
                            } catch (SeaTunnelEngineException e) {
                                Assertions.assertTrue(false);
                            }
                        });

        // pipeline will leave running state
        await().atMost(200000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNotEquals(
                                        PipelineStatus.RUNNING,
                                        server2.getCoordinatorService()
                                                .getJobMaster(jobId)
                                                .getPhysicalPlan()
                                                .getPipelineList()
                                                .get(0)
                                                .getPipelineState()));

        // pipeline will recovery running state
        await().atMost(200000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        PipelineStatus.RUNNING,
                                        server2.getCoordinatorService()
                                                .getJobMaster(jobId)
                                                .getPhysicalPlan()
                                                .getPipelineList()
                                                .get(0)
                                                .getPipelineState()));

        server2.getCoordinatorService().cancelJob(jobId);

        // because runningJobMasterMap is empty and we have no JobHistoryServer, so return finished.
        await().atMost(200000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.CANCELED,
                                        server2.getCoordinatorService().getJobStatus(jobId)));
        instance2.shutdown();
    }

    @Test
    @SetEnvironmentVariable(
            key = "ST_DOCKER_MEMBER_LIST",
            value = "127.0.0.1,127.0.0.2,127.0.0.3,127.0.0.4")
    public void testDockerEnvOverwrite() {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        if (seaTunnelConfig
                .getHazelcastConfig()
                .getNetworkConfig()
                .getJoin()
                .getTcpIpConfig()
                .isEnabled()) {
            Assertions.assertEquals(
                    4,
                    seaTunnelConfig
                            .getHazelcastConfig()
                            .getNetworkConfig()
                            .getJoin()
                            .getTcpIpConfig()
                            .getMembers()
                            .size());
        }
    }

    @Disabled("Performance test, not suitable for regular unit test execution")
    @Test
    void testDistributedMetricsPerformance() throws Exception {
        String clusterName = TestUtils.getClusterName("testDistributedMetricsPerformance");
        HazelcastInstanceImpl instance1 =
                SeaTunnelServerStarter.createHazelcastInstance(clusterName);
        HazelcastInstanceImpl instance2 =
                SeaTunnelServerStarter.createHazelcastInstance(clusterName);
        HazelcastInstanceImpl instance3 =
                SeaTunnelServerStarter.createHazelcastInstance(clusterName);

        await().atMost(20000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        3, instance1.getCluster().getMembers().size()));

        ExecutorService executor = Executors.newFixedThreadPool(32);
        try {
            NodeEngineImpl nodeEngine = instance2.node.getNodeEngine();
            Map<TaskLocation, SeaTunnelMetricsContext> localMap = new HashMap<>();
            for (int i = 0; i < 20000; i++) {
                TaskLocation taskLocation = new TaskLocation();
                taskLocation.setTaskID(i);
                localMap.put(taskLocation, new SeaTunnelMetricsContext());
            }

            // warm-up
            runOps(executor, nodeEngine, localMap, 100);

            int ops = 100;
            double seconds = runOps(executor, nodeEngine, localMap, ops);
            double tps = ops / seconds;

            System.out.printf("Distributed metrics performance:%n");
            System.out.printf("- ops: %d, seconds: %.3f, ops/s: %.0f%n", ops, seconds, tps);
        } finally {
            executor.shutdown();
            executor.awaitTermination(30, TimeUnit.SECONDS);
            instance1.shutdown();
            instance2.shutdown();
            instance3.shutdown();
        }
    }

    private double runOps(
            ExecutorService executor,
            NodeEngineImpl nodeEngine,
            Map<TaskLocation, SeaTunnelMetricsContext> localMap,
            int ops) {

        CountDownLatch startGate = new CountDownLatch(1);

        CompletableFuture<Long>[] futures = new CompletableFuture[ops];

        for (int i = 0; i < ops; i++) {
            futures[i] =
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    startGate.await();
                                    long start = System.nanoTime();
                                    nodeEngine
                                            .getOperationService()
                                            .createInvocationBuilder(
                                                    SeaTunnelServer.SERVICE_NAME,
                                                    new ReportMetricsOperation(localMap),
                                                    nodeEngine.getMasterAddress())
                                            .setCallTimeout(120_000)
                                            .invoke()
                                            .get();
                                    long end = System.nanoTime();
                                    return end - start;
                                } catch (Exception e) {
                                    throw new CompletionException(e);
                                }
                            },
                            executor);
        }

        long startNs = System.nanoTime();
        startGate.countDown();

        long[] durations = new long[ops];
        for (int i = 0; i < ops; i++) {
            durations[i] = futures[i].join();
        }

        long elapsedNs = System.nanoTime() - startNs;
        double avgSeconds = Arrays.stream(durations).average().orElse(0) / 1_000_000_000.0;

        System.out.printf("Average completion time per op: %.6f seconds%n", avgSeconds);

        return elapsedNs / 1_000_000_000.0;
    }

    private static class InterruptiblePendingJobQueue extends PeekBlockingQueue<PendingJobInfo> {
        private final CountDownLatch putStarted = new CountDownLatch(1);
        private final CountDownLatch releasePut = new CountDownLatch(1);
        private volatile Thread insertingThread;

        private InterruptiblePendingJobQueue() {
            super(PendingJobInfo::getJobId);
        }

        @Override
        public void put(PendingJobInfo element) throws InterruptedException {
            insertingThread = Thread.currentThread();
            putStarted.countDown();
            try {
                releasePut.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            super.put(element);
        }

        private void interruptInsertion() {
            Thread thread = insertingThread;
            Assertions.assertNotNull(thread, "the pending queue insertion must have started");
            thread.interrupt();
        }
    }

    /**
     * Records every pending-queue publication attempt per job id, so a regression test can assert
     * that a stale admission never inserts after the successor restored the job and that the
     * successor's own insertion is the only one for that job id.
     */
    private static class RecordingPendingJobQueue extends PeekBlockingQueue<PendingJobInfo> {
        private final Map<Long, AtomicInteger> publications = new ConcurrentHashMap<>();

        private RecordingPendingJobQueue() {
            super(PendingJobInfo::getJobId);
        }

        @Override
        public void put(PendingJobInfo element) throws InterruptedException {
            publications
                    .computeIfAbsent(element.getJobId(), ignored -> new AtomicInteger())
                    .incrementAndGet();
            super.put(element);
        }

        private int publicationAttempts(Long jobId) {
            AtomicInteger attempts = publications.get(jobId);
            return attempts == null ? 0 : attempts.get();
        }
    }

    private static class AlwaysInterruptedPendingJobQueue
            extends PeekBlockingQueue<PendingJobInfo> {
        private AlwaysInterruptedPendingJobQueue() {
            super(PendingJobInfo::getJobId);
        }

        @Override
        public void put(PendingJobInfo element) throws InterruptedException {
            throw new InterruptedException("test interruption");
        }
    }

    private static class JobInformation {

        public final HazelcastInstanceImpl coordinatorServiceTest;
        public final CoordinatorService coordinatorService;
        public final Long jobId;

        public JobInformation(
                HazelcastInstanceImpl coordinatorServiceTest,
                CoordinatorService coordinatorService,
                Long jobId) {
            this.coordinatorServiceTest = coordinatorServiceTest;
            this.coordinatorService = coordinatorService;
            this.jobId = jobId;
        }
    }
}
