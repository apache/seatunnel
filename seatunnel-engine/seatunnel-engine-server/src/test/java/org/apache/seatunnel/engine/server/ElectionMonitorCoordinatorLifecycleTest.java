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

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.ElectionEventType;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.ElectionOverviewSnapshot;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.FailureReasonCode;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.OperationStatus;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.internal.cluster.impl.ClusterServiceImpl;
import com.hazelcast.logging.ILogger;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.AbstractMap;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;

class ElectionMonitorCoordinatorLifecycleTest {

    @Test
    void testActivationJobRestoreAndStepDownLifecycle() throws Exception {
        TestHarness harness = new TestHarness();
        try {
            ElectionOverviewSnapshot initial = harness.monitor.getOverview();
            Assertions.assertEquals(0, initial.getActiveMasterCount());
            Assertions.assertFalse(initial.isCoordinatorActive());

            harness.masterFlag.set(true);
            invokeCheckNewActiveMaster(harness.coordinator);

            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                ElectionOverviewSnapshot active = harness.monitor.getOverview();
                                Assertions.assertEquals(1, active.getActiveMasterCount());
                                Assertions.assertTrue(active.isCoordinatorActive());
                                Assertions.assertNotNull(active.getLatestActivation());
                                Assertions.assertEquals(
                                        OperationStatus.SUCCEEDED,
                                        active.getLatestActivation().getStatus());
                                Assertions.assertNotNull(active.getLatestJobRestore());
                                Assertions.assertEquals(
                                        OperationStatus.COMPLETED,
                                        active.getLatestJobRestore().getStatus());
                                Assertions.assertEquals(
                                        0, active.getLatestJobRestore().getRestoredJobCount());
                                Assertions.assertEquals(
                                        0, active.getLatestJobRestore().getFailedJobCount());
                                Assertions.assertFalse(active.getInProgress().isActivating());
                                Assertions.assertFalse(active.getInProgress().isJobRestoring());
                            });

            harness.masterFlag.set(false);
            invokeCheckNewActiveMaster(harness.coordinator);

            ElectionOverviewSnapshot steppedDown = harness.monitor.getOverview();
            Assertions.assertEquals(0, steppedDown.getActiveMasterCount());
            Assertions.assertFalse(steppedDown.isCoordinatorActive());
            Assertions.assertFalse(steppedDown.getInProgress().isActivating());
            Assertions.assertFalse(steppedDown.getInProgress().isJobRestoring());
            Assertions.assertEquals(
                    ElectionEventType.STEPPED_DOWN, steppedDown.getHistory().get(0).getEventType());
        } finally {
            harness.coordinator.shutdown();
        }
    }

    @Test
    void testStepDownWhileJobRestoreWaitingForWorkersDropsStaleFailureCallback() throws Exception {
        TestHarness harness = new TestHarness();
        JobInfo jobInfo = Mockito.mock(JobInfo.class);
        Set<java.util.Map.Entry<Object, Object>> entries =
                Collections.singleton(new AbstractMap.SimpleEntry<>(9001L, jobInfo));
        Mockito.when(harness.runningJobInfoIMap.entrySet()).thenReturn(entries);
        Mockito.when(harness.runningJobStateIMap.get(9001L)).thenReturn(JobStatus.RUNNING);
        Mockito.when(harness.resourceManager.workerCount(Mockito.anyMap())).thenReturn(0);

        try {
            harness.masterFlag.set(true);
            invokeCheckNewActiveMaster(harness.coordinator);

            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            harness.monitor
                                                    .getOverview()
                                                    .getInProgress()
                                                    .isJobRestoring()));

            PassiveCompletableFuture<?> restoreFuture = getRestoreFuture(harness.coordinator);

            harness.masterFlag.set(false);
            invokeCheckNewActiveMaster(harness.coordinator);

            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(restoreFuture.isDone()));

            ElectionOverviewSnapshot afterStepDown = harness.monitor.getOverview();
            Assertions.assertFalse(afterStepDown.getInProgress().isActivating());
            Assertions.assertFalse(afterStepDown.getInProgress().isJobRestoring());
            Assertions.assertNull(afterStepDown.getLatestJobRestore());
            Assertions.assertEquals(2, afterStepDown.getHistory().size());
            Assertions.assertEquals(
                    ElectionEventType.STEPPED_DOWN,
                    afterStepDown.getHistory().get(0).getEventType());
            Assertions.assertEquals(
                    ElectionEventType.ACTIVATION_SUCCEEDED,
                    afterStepDown.getHistory().get(1).getEventType());
        } finally {
            harness.coordinator.shutdown();
        }
    }

    @Test
    void testStaleCleanupEntryNotCountedAsRestoredJob() throws Exception {
        TestHarness harness = new TestHarness();
        JobInfo staleJobInfo = Mockito.mock(JobInfo.class);
        Set<java.util.Map.Entry<Object, Object>> entries =
                Collections.singleton(new AbstractMap.SimpleEntry<>(9002L, staleJobInfo));
        Mockito.when(harness.runningJobInfoIMap.entrySet()).thenReturn(entries);
        Mockito.when(harness.runningJobStateIMap.get(9002L)).thenReturn(null);
        Mockito.when(harness.resourceManager.workerCount(Mockito.anyMap())).thenReturn(1);

        try {
            harness.masterFlag.set(true);
            invokeCheckNewActiveMaster(harness.coordinator);

            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertNotNull(
                                            harness.monitor.getOverview().getLatestJobRestore()));

            Mockito.verify(harness.runningJobInfoIMap).remove(9002L);
            ElectionOverviewSnapshot snapshot = harness.monitor.getOverview();
            Assertions.assertEquals(
                    OperationStatus.COMPLETED, snapshot.getLatestJobRestore().getStatus());
            Assertions.assertEquals(0, snapshot.getLatestJobRestore().getRestoredJobCount());
            Assertions.assertEquals(0, snapshot.getLatestJobRestore().getFailedJobCount());
        } finally {
            harness.coordinator.shutdown();
        }
    }

    @Test
    void testActivationErrorClearsInProgressAndRethrows() throws Exception {
        TestHarness harness = new TestHarness();
        Mockito.doThrow(new AssertionError("metrics init error"))
                .when(harness.server)
                .startRealtimeMetricsService(Mockito.any());

        try {
            harness.masterFlag.set(true);
            InvocationTargetException thrown =
                    Assertions.assertThrows(
                            InvocationTargetException.class,
                            () -> invokeCheckNewActiveMaster(harness.coordinator));
            Assertions.assertInstanceOf(AssertionError.class, thrown.getCause());
            Assertions.assertEquals("metrics init error", thrown.getCause().getMessage());

            ElectionOverviewSnapshot snapshot = harness.monitor.getOverview();
            Assertions.assertFalse(snapshot.isCoordinatorActive());
            Assertions.assertFalse(snapshot.getInProgress().isActivating());
            Assertions.assertFalse(snapshot.getInProgress().isJobRestoring());
            Assertions.assertNotNull(snapshot.getLatestActivation());
            Assertions.assertEquals(
                    OperationStatus.FAILED, snapshot.getLatestActivation().getStatus());
            Assertions.assertEquals(
                    FailureReasonCode.INTERNAL_ERROR,
                    snapshot.getLatestActivation().getFailureCode());
            Assertions.assertFalse(
                    snapshot.getLatestActivation()
                            .getFailureReason()
                            .contains("metrics init error"));
            Assertions.assertEquals(
                    ElectionEventType.ACTIVATION_FAILED,
                    snapshot.getHistory().get(0).getEventType());
        } finally {
            harness.coordinator.shutdown();
        }
    }

    private static void invokeCheckNewActiveMaster(CoordinatorService coordinatorService)
            throws Exception {
        Method method = CoordinatorService.class.getDeclaredMethod("checkNewActiveMaster");
        method.setAccessible(true);
        method.invoke(coordinatorService);
    }

    private static PassiveCompletableFuture<?> getRestoreFuture(
            CoordinatorService coordinatorService) {
        return ReflectionUtils.getField(
                        coordinatorService, "restoreAllJobFromMasterNodeSwitchFuture")
                .map(PassiveCompletableFuture.class::cast)
                .orElseThrow(AssertionError::new);
    }

    private static final class TestHarness {
        final AtomicBoolean masterFlag = new AtomicBoolean(false);
        final SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        final ResourceManager resourceManager = Mockito.mock(ResourceManager.class);

        @SuppressWarnings("unchecked")
        final IMap<Object, Object> runningJobInfoIMap = Mockito.mock(IMap.class);

        @SuppressWarnings("unchecked")
        final IMap<Object, Object> runningJobStateIMap = Mockito.mock(IMap.class);

        final ElectionMonitorService monitor;
        final CoordinatorService coordinator;

        @SuppressWarnings("unchecked")
        TestHarness() {
            Node node = Mockito.mock(Node.class);
            ClusterServiceImpl clusterService = Mockito.mock(ClusterServiceImpl.class);
            Address masterAddress = Address.createUnresolvedAddress("10.0.0.1", 5801);
            Mockito.when(node.getClusterService()).thenReturn(clusterService);
            Mockito.when(node.getMasterAddress()).thenReturn(masterAddress);
            Mockito.when(node.isMaster()).thenAnswer(invocation -> masterFlag.get());

            AtomicReference<CoordinatorService> coordinatorRef = new AtomicReference<>();
            this.monitor =
                    new ElectionMonitorService(
                            node,
                            () ->
                                    coordinatorRef.get() != null
                                            && coordinatorRef.get().isCoordinatorActive());

            NodeEngineImpl nodeEngine = Mockito.mock(NodeEngineImpl.class);
            ILogger logger = Mockito.mock(ILogger.class);
            HazelcastInstanceImpl hazelcastInstance = Mockito.mock(HazelcastInstanceImpl.class);
            IMap<Object, Object> defaultMap = Mockito.mock(IMap.class);
            Mockito.when(defaultMap.entrySet()).thenReturn(Collections.emptySet());
            Mockito.when(runningJobInfoIMap.entrySet()).thenReturn(Collections.emptySet());
            Mockito.when(nodeEngine.getLogger(Mockito.any(Class.class))).thenReturn(logger);
            Mockito.when(nodeEngine.getHazelcastInstance()).thenReturn(hazelcastInstance);
            Mockito.when(hazelcastInstance.getMap(Mockito.anyString()))
                    .thenAnswer(
                            invocation -> {
                                String name = invocation.getArgument(0);
                                if (Constant.IMAP_RUNNING_JOB_INFO.equals(name)) {
                                    return runningJobInfoIMap;
                                }
                                if (Constant.IMAP_RUNNING_JOB_STATE.equals(name)) {
                                    return runningJobStateIMap;
                                }
                                return defaultMap;
                            });

            SeaTunnelEngineContext engineContext = Mockito.mock(SeaTunnelEngineContext.class);
            EngineStateStores stateStores = Mockito.mock(EngineStateStores.class);
            Mockito.when(engineContext.getStateStores()).thenReturn(stateStores);
            Mockito.when(server.getEngineContext()).thenReturn(engineContext);
            Mockito.when(server.isMasterNode()).thenAnswer(invocation -> masterFlag.get());
            Mockito.when(server.getElectionMonitorService()).thenReturn(monitor);

            ResourceManagerFactory resourceManagerFactory =
                    Mockito.mock(ResourceManagerFactory.class);
            Mockito.when(resourceManagerFactory.createResourceManager(Mockito.any(), Mockito.any()))
                    .thenReturn(resourceManager);

            this.coordinator =
                    new CoordinatorService(
                            nodeEngine,
                            server,
                            engineContext,
                            new EngineConfig(),
                            resourceManagerFactory);
            coordinatorRef.set(this.coordinator);
            stopSchedulers(this.coordinator);
        }

        private static void stopSchedulers(CoordinatorService coordinatorService) {
            ReflectionUtils.getField(coordinatorService, "masterActiveListener")
                    .map(ScheduledExecutorService.class::cast)
                    .ifPresent(TestHarness::shutdownScheduler);
            ReflectionUtils.getField(coordinatorService, "pipelineCleanupScheduler")
                    .map(ScheduledExecutorService.class::cast)
                    .ifPresent(TestHarness::shutdownScheduler);
        }

        private static void shutdownScheduler(ScheduledExecutorService scheduler) {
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
    }
}
