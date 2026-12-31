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

package org.apache.seatunnel.resource.process;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions.WorkerServerConfigOptions;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.common.runtime.WorkerExecutionMode;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointEndOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskRestoreOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskStartOperation;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipStatus;
import org.apache.seatunnel.engine.server.master.ownership.TaskGroupOwnershipChecker;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceEventHandler;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDriver;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProcessFactory;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.sink.SinkRegisterOperation;
import org.apache.seatunnel.engine.server.task.operation.source.CloseIdleReaderOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceRegisterOperation;
import org.apache.seatunnel.resource.process.admission.SamplingTrigger;
import org.apache.seatunnel.resource.process.client.ProcessWatch;
import org.apache.seatunnel.resource.process.client.TaskExecutorProcess;
import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.lease.WorkerOwnership;
import org.apache.seatunnel.resource.process.task.TaskCommands;
import org.apache.seatunnel.resource.process.task.TaskOperationRouting;
import org.apache.seatunnel.resource.process.task.message.TaskMetricsReport;
import org.apache.seatunnel.resource.process.worker.TaskIpcAdapter;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.impl.MemberImpl;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.internal.cluster.ClusterService;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.properties.ClusterProperty;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class ProcessResourceManagerTest {

    @Test
    void failedExitObserversDoNotReleaseALiveExecutor() throws Exception {
        Process process = mock(Process.class);
        ProcessHandle handle = mock(ProcessHandle.class);
        when(process.toHandle()).thenReturn(handle);
        when(process.isAlive()).thenReturn(true);
        when(process.getOutputStream()).thenReturn(OutputStream.nullOutputStream());
        when(process.onExit()).thenThrow(new IllegalStateException("exit observer unavailable"));
        CompletableFuture<ProcessHandle> observed = new CompletableFuture<>();
        when(handle.onExit()).thenReturn(observed);
        TaskExecutorProcess child =
                new TaskExecutorProcess(
                        process, mock(InternalSerializationService.class), process::getInputStream);
        observed.completeExceptionally(new IllegalStateException("observer failed"));
        assertFalse(child.getTerminated().isDone());
        when(process.isAlive()).thenReturn(false);
        child.getTerminated().get(5, TimeUnit.SECONDS);
        child.getChannel().close();
    }

    @Test
    void onlyClusterMembersWithAWorkerRoleSelectTheProcessProvider() {
        SeaTunnelConfig config = new SeaTunnelConfig();
        EngineConfig engine = config.getEngineConfig();
        assertEquals(SeaTunnelServer.class, WorkerProcessFactory.resolve(config).get().getClass());

        engine.setWorkerResourceManager(WorkerExecutionMode.PROCESS);
        engine.setClusterRole(EngineConfig.ClusterRole.MASTER);
        assertEquals(SeaTunnelServer.class, WorkerProcessFactory.resolve(config).get().getClass());
        engine.setClusterRole(EngineConfig.ClusterRole.WORKER);
        assertEquals(
                SeaTunnelProcessWorker.class,
                WorkerProcessFactory.resolve(config).get().getClass());
        engine.setClusterRole(EngineConfig.ClusterRole.MASTER_AND_WORKER);
        assertEquals(
                SeaTunnelProcessWorker.class,
                WorkerProcessFactory.resolve(config).get().getClass());
        engine.setMode(ExecutionMode.LOCAL);
        assertEquals(SeaTunnelServer.class, WorkerProcessFactory.resolve(config).get().getClass());
    }

    @Test
    void adapterRoutesByRecipientAndKeepsCheckpointErrorsOnTheMaster() {
        TaskLocation reader = new TaskLocation(new TaskGroupLocation(12, 1, 1), 1, 0);
        TaskLocation coordinator = new TaskLocation(new TaskGroupLocation(12, 1, 2), 1, 0);
        SourceRegisterOperation registration = new SourceRegisterOperation(reader, coordinator);
        assertEquals(coordinator, TaskOperationRouting.workerTarget(registration));
        assertEquals(
                coordinator,
                TaskOperationRouting.workerTarget(new SinkRegisterOperation(reader, coordinator)));
        assertEquals(TaskCommands.INVOKE, TaskOperationRouting.workerCommand(registration));
        assertEquals(
                TaskCommands.CHECKPOINT_CALLBACK,
                TaskOperationRouting.workerCommand(
                        new NotifyTaskRestoreOperation(reader, List.of())));
        assertEquals(
                TaskCommands.CHECKPOINT_CALLBACK,
                TaskOperationRouting.workerCommand(new NotifyTaskStartOperation(reader)));
        assertEquals(
                TaskCommands.CHECKPOINT_CALLBACK,
                TaskOperationRouting.workerCommand(
                        new CheckpointFinishedOperation(reader, 1L, true)));
        assertEquals(
                TaskCommands.CHECKPOINT_CALLBACK,
                TaskOperationRouting.workerCommand(new CheckpointEndOperation(reader, 1L, true)));
        assertFalse(TaskOperationRouting.targetsJob(registration, 123));
        CheckpointErrorReportOperation report =
                new CheckpointErrorReportOperation(
                        reader, new IllegalStateException("checkpoint failed"));
        assertFalse(TaskOperationRouting.targetsJob(report, 12));
        assertTrue(TaskOperationRouting.permitsMasterOperation(report, 12));
        assertFalse(TaskOperationRouting.permitsMasterOperation(report, 123));
        assertFalse(
                TaskOperationRouting.permitsMasterOperation(
                        new CloseIdleReaderOperation(123, reader), 123));
    }

    @Test
    void watchReportsOneExpiredLeaseAndIgnoresIntentionalShutdown() throws Exception {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        ResourceEventHandler<TaskExecutorProcess> events = mock(ResourceEventHandler.class);
        try (ProcessWatch watch = new ProcessWatch(events, executor)) {
            Process process = mock(Process.class);
            ProcessHandle handle = mock(ProcessHandle.class);
            when(process.toHandle()).thenReturn(handle);
            when(handle.destroyForcibly()).thenReturn(true);
            when(process.isAlive()).thenReturn(true);
            when(process.getOutputStream()).thenReturn(OutputStream.nullOutputStream());
            CompletableFuture<Process> exit = new CompletableFuture<>();
            when(process.onExit()).thenReturn(exit);
            TaskExecutorProcess child =
                    new TaskExecutorProcess(
                            process,
                            mock(InternalSerializationService.class),
                            process::getInputStream);
            watch.register(child);
            child.renewLease();
            child.checkLease(System.nanoTime());
            verify(handle, never()).destroyForcibly();
            long expired = System.nanoTime() + TimeUnit.MINUTES.toNanos(2);
            child.checkLease(expired);
            child.checkLease(expired);
            verify(handle, times(1)).destroyForcibly();
            verifyNoInteractions(events);
            when(process.isAlive()).thenReturn(false);
            when(process.exitValue()).thenReturn(137);
            exit.complete(process);
            executor.submit(() -> {}).get(5, TimeUnit.SECONDS);
            verify(events).onWorkerTerminated(eq(child), eq("IPC lease expired. Exit code 137"));
            assertTrue(watch.snapshot().isEmpty());

            CompletableFuture<Process> normalExit = new CompletableFuture<>();
            when(process.onExit()).thenReturn(normalExit);
            TaskExecutorProcess released =
                    new TaskExecutorProcess(
                            process,
                            mock(InternalSerializationService.class),
                            process::getInputStream);
            watch.register(released);
            when(process.waitFor(3, TimeUnit.SECONDS)).thenReturn(true);
            CompletableFuture<Void> release = released.release();
            normalExit.complete(process);
            release.get(5, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(5, TimeUnit.SECONDS);
            verify(events, times(1)).onWorkerTerminated(any(), any());
            verify(events, never()).onError(any());
        } finally {
            executor.shutdownNow();
        }
    }

    private static SeaTunnelServer workerServer() throws Exception {
        SeaTunnelServer server = mock(SeaTunnelServer.class, RETURNS_DEEP_STUBS);
        NodeEngineImpl node = server.getNodeEngine();
        when(server.getSeaTunnelConfig()).thenReturn(new SeaTunnelConfig());
        when(node.getProperties().getMillis(ClusterProperty.MAX_NO_HEARTBEAT_SECONDS))
                .thenReturn(60000L);
        MemberImpl member = mock(MemberImpl.class);
        when(member.getUuid()).thenReturn(UUID.randomUUID());
        when(member.getAttributes()).thenReturn(Map.of());
        when(node.getLocalMember()).thenReturn(member);
        Address local = new Address("127.0.0.1", 5801);
        ClusterService cluster = mock(ClusterService.class);
        when(cluster.getThisAddress()).thenReturn(local);
        when(cluster.getMember(local)).thenReturn(member);
        when(node.getClusterService()).thenReturn(cluster);
        when(node.getThisAddress()).thenReturn(local);
        when(node.getMasterAddress()).thenReturn(local);
        when(node.isRunning()).thenReturn(true);
        CoordinatorService coordinator = mock(CoordinatorService.class);
        when(server.getCoordinatorService()).thenReturn(coordinator);
        when(coordinator.checkTaskGroupOwnership(any(), any(), any()))
                .thenAnswer(
                        call ->
                                TaskGroupOwnershipChecker.check(
                                        call.getArgument(0),
                                        call.getArgument(1),
                                        call.getArgument(2),
                                        coordinator::getJobMaster,
                                        coordinator::isJobRestoreInProgress));
        JobMaster jobMaster = mock(JobMaster.class);
        when(coordinator.getJobMaster(any())).thenReturn(jobMaster);
        UUID memberId = member.getUuid();
        when(jobMaster.checkTaskGroupOwnership(anyInt(), any(), eq(local), eq(memberId)))
                .thenAnswer(
                        call -> {
                            Map<OwnershipClaim, Byte> decisions = new HashMap<>();
                            call.<Collection<OwnershipClaim>>getArgument(1)
                                    .forEach(claim -> decisions.put(claim, OwnershipStatus.OWNED));
                            return decisions;
                        });
        return server;
    }

    @Test
    void combinedMemberUsesTheMasterAssignmentEvenWhenTheLocalSlotIsStillLive() throws Exception {
        SeaTunnelServer server = workerServer();
        WorkerOwnership ownership = new WorkerOwnership(server, () -> {});
        TaskGroupLocation group = new TaskGroupLocation(1, 1, 1);
        OwnershipClaim first = new OwnershipClaim(group, "first", 1, false);
        OwnershipClaim replacement = new OwnershipClaim(group, "replacement", 2, false);
        JobMaster master = server.getCoordinatorService().getJobMaster(1L);
        Address worker = server.getNodeEngine().getThisAddress();
        when(master.checkTaskGroupOwnership(eq(1), any(), eq(worker), any()))
                .thenReturn(Map.of(first, OwnershipStatus.OWNED))
                .thenReturn(Map.of(replacement, OwnershipStatus.OWNED));
        assertTrue(ownership.authorize(first));
        assertFalse(ownership.authorize(first));
        assertTrue(ownership.authorize(replacement));
    }

    @Test
    void oldMasterCannotConfirmDeploymentAfterAnElection() throws Exception {
        SeaTunnelServer server = workerServer();
        NodeEngineImpl node = server.getNodeEngine();
        Address previous = node.getThisAddress();
        Address replacement = new Address("127.0.0.1", 5802);
        when(node.getMasterAddress()).thenReturn(previous, replacement);
        WorkerOwnership ownership = new WorkerOwnership(server, () -> {});
        OwnershipClaim claim =
                new OwnershipClaim(new TaskGroupLocation(1, 1, 1), "grant", 11, false);

        CompletionException failure =
                assertThrows(CompletionException.class, () -> ownership.authorize(claim));

        assertTrue(failure.getCause().getMessage().contains("Master changed"));
        verify(server.getCoordinatorService().getJobMaster(1L))
                .checkTaskGroupOwnership(eq(1), eq(List.of(claim)), eq(previous), any());
    }

    @Test
    void sameAddressMasterReplacementInvalidatesTheOutstandingReply() throws Exception {
        SeaTunnelServer server = workerServer();
        NodeEngineImpl node = server.getNodeEngine();
        Address local = node.getThisAddress();
        MemberImpl original = node.getClusterService().getMember(local);
        MemberImpl replacement = mock(MemberImpl.class);
        when(replacement.getUuid()).thenReturn(UUID.randomUUID());
        when(node.getClusterService().getMember(local)).thenReturn(original, replacement);
        WorkerOwnership ownership = new WorkerOwnership(server, () -> {});
        OwnershipClaim claim =
                new OwnershipClaim(new TaskGroupLocation(1, 1, 1), "grant", 11L, false);
        CompletionException failure =
                assertThrows(CompletionException.class, () -> ownership.authorize(claim));
        assertTrue(failure.getCause().getMessage().contains("Master changed"));
    }

    @Test
    void lateRenewalCannotRevokeTheNextPhaseOrDeployment() throws Exception {
        SeaTunnelServer server = workerServer();
        WorkerOwnership ownership = new WorkerOwnership(server, () -> {});
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        try (TaskGroupReports reports = new TaskGroupReports(event -> {})) {
            ownership.start(scheduler);
            JobAllocation job =
                    new JobAllocation(1, 0, reports, ownership, 512, IpcSettings.defaults());
            assertTrue(job.reserveSlot("old"));
            TaskGroupDeployment old = job.claim(new TaskGroupDeployment(deployment(11), "old"));
            old.dispatched = true;
            job.complete(old, TaskDeployState.success());
            JobMaster master = server.getCoordinatorService().getJobMaster(1L);
            TaskGroupDeployment next = new TaskGroupDeployment(deployment(12), "new");
            doAnswer(
                            call -> {
                                job.onStatus(
                                        old.id,
                                        new TaskExecutionState(old.group, ExecutionState.FINISHED));
                                return Map.of();
                            })
                    .when(master)
                    .checkTaskGroupOwnership(eq(1), eq(List.of(old.claim)), any(), any());
            assertThrows(IllegalStateException.class, job::renewOwnership);
            assertFalse(job.isActive(old.group));
            doAnswer(
                            call -> {
                                assertTrue(job.reserveSlot("new"));
                                job.claim(next);
                                next.dispatched = true;
                                job.complete(next, TaskDeployState.success());
                                return Map.of();
                            })
                    .when(master)
                    .checkTaskGroupOwnership(
                            eq(1), eq(List.of(old.claim.forCallback())), any(), any());
            assertThrows(IllegalStateException.class, job::renewOwnership);
            assertTrue(job.isActive(next.group));
            assertTrue(job.renewOwnership());
            verify(master).checkTaskGroupOwnership(eq(1), eq(List.of(next.claim)), any(), any());
        } finally {
            scheduler.shutdownNow();
        }
    }

    @Test
    void loadHeartbeatUsesTheAdmissionSampleInsteadOfTheParentHeap() throws Exception {
        SeaTunnelServer server = workerServer();
        EngineConfig config = server.getSeaTunnelConfig().getEngineConfig();
        ProcessResourceManager manager = mock(ProcessResourceManager.class);
        when(manager.getEngineConfig()).thenReturn(config);
        ProcessSlotService slots =
                spy(
                        new ProcessSlotService(
                                server.getNodeEngine(),
                                mock(TaskExecutionService.class),
                                config.getSlotServiceConfig(),
                                manager));
        WorkerProfile profile = new WorkerProfile();
        SystemLoadInfo sample = new SystemLoadInfo(0.8, 0.6);
        profile.setSystemLoadInfo(sample);
        doReturn(profile).when(slots).getWorkerProfile();
        doReturn(0.1).when(slots).getMemPercentage();
        doReturn(0.2).when(slots).getCpuPercentage();

        assertSame(sample, slots.getWorkerProfileWithSystemLoad().getSystemLoadInfo());
        profile.setSystemLoadInfo(null);
        assertNull(slots.getWorkerProfileWithSystemLoad().getSystemLoadInfo());
        verify(slots, never()).getMemPercentage();
        verify(slots, never()).getCpuPercentage();
    }

    @Test
    void rejectedProcessReservationReturnsSlotBeforeTheNextRequest() throws Exception {
        SeaTunnelServer server = workerServer();
        SlotServiceConfig config =
                server.getSeaTunnelConfig().getEngineConfig().getSlotServiceConfig();
        config.setDynamicSlot(false);
        config.setSlotNum(2);
        ResourceManagerDriver<TaskExecutorProcess> driver = mock(ResourceManagerDriver.class);
        try (ProcessResourceManager manager =
                new ProcessResourceManager(server, driver, event -> {})) {
            manager.init();
            ProcessSlotService slots =
                    new ProcessSlotService(
                            server.getNodeEngine(),
                            mock(TaskExecutionService.class),
                            config,
                            manager);
            slots.init();
            try {
                ResourceProfile request = new ResourceProfile();
                SlotProfile first;
                SlotAndWorkerProfile denied;
                // Keep periodic heartbeats out of the sequence while counting reply snapshots.
                synchronized (slots) {
                    long sequence = snapshotSequence(slots.getWorkerProfile());
                    SlotAndWorkerProfile granted = slots.requestSlot(1L, request, "original");
                    first = granted.getSlotProfile();
                    assertNotNull(first);
                    assertEquals(sequence + 1, snapshotSequence(granted.getWorkerProfile()));
                    SlotAndWorkerProfile replay = slots.requestSlot(1L, request, "original");
                    assertEquals(first, replay.getSlotProfile());
                    assertEquals(sequence + 2, snapshotSequence(replay.getWorkerProfile()));
                    assertThrows(
                            IllegalStateException.class,
                            () -> slots.requestSlot(2L, request, "original"));
                    assertThrows(
                            IllegalStateException.class,
                            () -> slots.requestSlot(1L, request, "original", 128));
                    denied = slots.requestSlot(2L, request, "retry");
                    assertEquals(sequence + 3, snapshotSequence(denied.getWorkerProfile()));
                }
                assertNull(denied.getSlotProfile());
                assertEquals(1, denied.getWorkerProfile().getAssignedSlots().length);
                assertEquals(1, denied.getWorkerProfile().getUnassignedSlots().length);
                assertFalse(denied.getWorkerProfile().accepts(2L));
                SlotProfile shared = slots.requestSlot(1L, request).getSlotProfile();
                assertNotNull(shared);
                slots.releaseSlot(1L, first);
                assertNull(slots.requestSlot(2L, request).getSlotProfile());
                slots.releaseSlot(1L, shared);
                // A refused request must not leave an entry that could bypass admission on retry.
                assertNotNull(slots.requestSlot(2L, request, "retry").getSlotProfile());
                slots.reset();
                assertEquals(0, slots.getWorkerProfile().getAssignedSlots().length);
                assertTrue(slots.getWorkerProfile().accepts(3L));
                assertNotNull(slots.requestSlot(3L, request, "retry").getSlotProfile());
                assertNotNull(slots.requestSlot(3L, request, "original").getSlotProfile());
                verify(driver, never()).requestWorker(any());
            } finally {
                slots.close();
            }
        }
    }

    private static long snapshotSequence(WorkerProfile profile) {
        return Long.parseLong(profile.processSummary().get("sequence"));
    }

    @Test
    void preallocationAndStaleTokensNeverLaunchExecutors() throws Exception {
        ResourceManagerDriver<TaskExecutorProcess> driver = mock(ResourceManagerDriver.class);
        SeaTunnelServer server = workerServer();
        server.getSeaTunnelConfig().getEngineConfig().setJobProcessMaxSlots(2);
        WorkerProfile profile = new WorkerProfile();
        try (ProcessResourceManager manager =
                new ProcessResourceManager(server, driver, event -> {})) {
            manager.init();
            assertTrue(manager.reserveSlot(1, "old"));
            manager.describe(profile);
            assertTrue(profile.accepts(1));
            assertFalse(profile.accepts(2));
            assertTrue(manager.reserveSlot(1, "second"));
            manager.describe(profile);
            assertFalse(profile.accepts(1));
            assertFalse(manager.reserveSlot(1, "overflow"));
            assertFalse(manager.reserveSlot(2, "third"));
            manager.releaseSlot(1, "old");
            manager.releaseSlot(1, "old");
            assertFalse(manager.reserveSlot(2, "third"));
            TaskGroupImmutableInformation info = deployment(1);
            assertThrows(IllegalStateException.class, () -> manager.deploy(info, "old"));
            manager.releaseSlot(1, "second");
            assertTrue(manager.reserveSlot(2, "third"));
            verify(driver, never()).requestWorker(any());
        }
    }

    @Test
    void eachJobChargesItsResolvedHeapAndIpcOnceUntilTheLastRelease() throws Exception {
        SeaTunnelServer server = workerServer();
        EngineConfig config = server.getSeaTunnelConfig().getEngineConfig();
        config.setJobProcessMaxHeapMb(16384);
        config.setJobProcessLimit(2);
        config.setWorkerLoadSampleIntervalMs(60000);
        config.setWorkerLoadMaxSampleAgeMs(120000);
        WorkerProfile profile = new WorkerProfile();
        try (ProcessResourceManager manager =
                new ProcessResourceManager(
                        server, mock(ResourceManagerDriver.class), event -> {})) {
            manager.init();
            manager.describe(profile);
            long available = Long.parseLong(profile.processSummary().get("remainingMemoryBytes"));
            assertThrows(
                    IllegalArgumentException.class, () -> manager.reserveSlot(1, "large", 16385));
            assertTrue(manager.reserveSlot(1, "first", 128));
            manager.describe(profile);
            long ipc = Long.parseLong(profile.processSummary().get("ipcReservedBytes"));
            assertTrue(ipc > 0 && ipc <= (96L << 20));
            assertTrue(profile.accepts(1, 128));
            assertFalse(profile.accepts(1, 256));
            assertFalse(manager.reserveSlot(1, "different", 256));
            assertTrue(manager.reserveSlot(1, "sibling", 128));
            manager.releaseSlot(1, "first");
            manager.describe(profile);
            assertEquals(
                    available - (128L << 20),
                    Long.parseLong(profile.processSummary().get("remainingMemoryBytes")));
            assertEquals(Long.toString(ipc), profile.processSummary().get("ipcReservedBytes"));
            manager.releaseSlot(1, "sibling");
            manager.describe(profile);
            assertEquals(
                    Long.toString(available), profile.processSummary().get("remainingMemoryBytes"));
            assertEquals("0", profile.processSummary().get("ipcReservedBytes"));

            assertTrue(manager.reserveSlot(1, "replacement", 256));
            manager.releaseSlot(1, "sibling");
            manager.describe(profile);
            assertEquals(
                    available - (256L << 20),
                    Long.parseLong(profile.processSummary().get("remainingMemoryBytes")));
            assertEquals("1", profile.processSummary().get("reserved"));
        }
    }

    @Test
    void ipcBacklogPausesStartsAndOnlyTheCongestedJobUntilDrained() {
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(3);
        ProcessAdmission admission = new ProcessAdmission(config, "worker", new Object());
        admission.sample(SamplingTrigger.HEARTBEAT);
        int heap = config.getJobProcessHeapMb();
        JobAllocation slow = new JobAllocation(1, 0, null, null, heap, admission.settings(heap));
        JobAllocation healthy = new JobAllocation(2, 0, null, null, heap, admission.settings(heap));
        slow.process = mock(TaskExecutorProcess.class, RETURNS_DEEP_STUBS);
        when(slow.process.getProcess().isAlive()).thenReturn(true);
        when(slow.process.getChannel().underPressure()).thenReturn(true);
        when(slow.process.getChannel().pendingRequests()).thenReturn(200);
        Map<Long, JobAllocation> jobs = Map.of(1L, slow, 2L, healthy);
        WorkerProfile profile = new WorkerProfile();
        admission.describe(jobs, profile);
        assertEquals("IPC backlog", profile.processSummary().get("reason"));
        assertEquals("200", profile.processSummary().get("ipcPendingRequests"));
        assertFalse(profile.accepts(3, 128));
        assertFalse(admission.accept(jobs, 1, heap));
        assertTrue(admission.accept(jobs, 2, heap));
        assertFalse(admission.accept(jobs, 3, 128));
        when(slow.process.getChannel().underPressure()).thenReturn(false);
        admission.describe(jobs, profile);
        assertTrue(profile.accepts(1, heap));
        assertTrue(profile.accepts(3, 128));
        assertTrue(admission.accept(jobs, 3, 128));
    }

    @Test
    void coldStartBudgetIsSharedBySlotsAndVisibleInWorkerDiagnostics() throws Exception {
        ResourceManagerDriver<TaskExecutorProcess> driver = mock(ResourceManagerDriver.class);
        SeaTunnelServer server = workerServer();
        EngineConfig config = server.getSeaTunnelConfig().getEngineConfig();
        config.setJobProcessLimit(3);
        config.setJobProcessMaxConcurrentStarts(1);
        WorkerProfile profile = new WorkerProfile();
        try (ProcessResourceManager manager =
                new ProcessResourceManager(server, driver, event -> {})) {
            manager.init();
            assertTrue(manager.reserveSlot(1, "first"));
            assertTrue(manager.reserveSlot(1, "second"));
            assertFalse(manager.reserveSlot(2, "blocked"));
            manager.describe(profile);
            assertTrue(profile.accepts(1));
            assertFalse(profile.accepts(2));
            assertEquals("0", profile.processSummary().get("available"));
            assertEquals("1", profile.processSummary().get("reserved"));
            assertEquals("1", profile.processSummary().get("rejected"));
            assertEquals(
                    WorkerServerConfigOptions.JOB_PROCESS_MAX_CONCURRENT_STARTS.key(),
                    profile.processSummary().get("reason"));
            manager.releaseSlot(1, "first");
            assertFalse(manager.reserveSlot(2, "blocked"));
            manager.releaseSlot(1, "second");
            assertTrue(manager.reserveSlot(2, "granted"));
            verify(driver, never()).requestWorker(any());
        }
    }

    @Test
    void failedLaunchHoldsCapacityUntilItsSlotIsReturned() throws Exception {
        ResourceManagerDriver<TaskExecutorProcess> driver = mock(ResourceManagerDriver.class);
        CompletableFuture<TaskExecutorProcess> launch = new CompletableFuture<>();
        launch.completeExceptionally(new IllegalStateException("executor could not start"));
        when(driver.requestWorker(any())).thenReturn(launch);
        SeaTunnelServer server = workerServer();
        BlockingQueue<TaskExecutionState> events = new LinkedBlockingQueue<>();
        try (ProcessResourceManager manager =
                new ProcessResourceManager(server, driver, events::add)) {
            manager.init();
            TaskGroupImmutableInformation info = deployment(1);
            assertTrue(manager.reserveSlot(info.getJobId(), "first"));
            TaskDeployState result = manager.deploy(info, "first");
            assertFalse(result.isSuccess());
            assertTrue(result.getThrowableMsg().contains("executor could not start"));
            assertFalse(manager.isActive(info.getTaskGroupLocation()));
            assertFalse(manager.reserveSlot(info.getJobId(), "retry"));
            assertFalse(manager.reserveSlot(2, "other"));

            manager.releaseSlot(info.getJobId(), "first");
            assertTrue(manager.reserveSlot(2, "other"));
            assertTrue(events.isEmpty(), "the deployment result already reports the failure");
            verify(driver).requestWorker(any());
            verify(driver, never()).releaseWorker(any());
        }
    }

    @Test
    void terminalReportSurvivesOverloadAndIsClearedOnlyAfterAcknowledgement() throws Exception {
        TaskGroupDeployment attempt = new TaskGroupDeployment(deployment(11), "grant");
        AtomicInteger calls = new AtomicInteger();
        BlockingQueue<TaskExecutionState> received = new LinkedBlockingQueue<>();
        CompletableFuture<Void> acknowledged = new CompletableFuture<>();
        try (TaskGroupReports reports =
                new TaskGroupReports(
                        state -> {
                            if (calls.getAndIncrement() == 0) {
                                throw new RejectedExecutionException("invocation queue full");
                            }
                            received.add(state);
                            acknowledged.join();
                        })) {
            reports.publish(
                    attempt, new TaskExecutionState(attempt.group, ExecutionState.FINISHED));
            assertSame(attempt, reports.pending(attempt.group));
            assertEquals(0, calls.get());
            attempt.result.complete(TaskDeployState.success());
            TaskExecutionState terminal = received.poll(10, TimeUnit.SECONDS);
            assertNotNull(terminal);
            assertEquals(attempt.id, terminal.getExecutionId());
            assertSame(attempt, reports.pending(attempt.group));
            acknowledged.complete(null);
            await().atMost(5, TimeUnit.SECONDS).until(() -> reports.pending(attempt.group) == null);
            assertEquals(2, calls.get());
        } finally {
            acknowledged.complete(null);
        }
    }

    @Test
    void failedLaunchAndLateReportCannotClearAReplacementReceipt() {
        TaskGroupDeployment first = new TaskGroupDeployment(deployment(11), "old");
        TaskGroupDeployment next = new TaskGroupDeployment(deployment(12), "new");
        BlockingQueue<TaskExecutionState> received = new LinkedBlockingQueue<>();
        try (TaskGroupReports reports = new TaskGroupReports(received::add)) {
            TaskExecutionState failed = new TaskExecutionState(first.group, ExecutionState.FAILED);
            reports.publish(first, failed);
            reports.supersede(first.group);
            reports.publish(next, failed);
            first.result.complete(TaskDeployState.success());
            assertSame(next, reports.pending(first.group));
            next.result.complete(
                    TaskDeployState.failed(new IllegalStateException("launch failed")));
            assertNull(reports.pending(first.group));
            assertTrue(received.isEmpty());
        }
    }

    @Test
    void failedOrDuplicateDeploymentCannotKeepAReleasedSlotActive() throws Exception {
        JobAllocation job =
                new JobAllocation(
                        1L,
                        0,
                        new TaskGroupReports(state -> {}),
                        new WorkerOwnership(workerServer(), () -> {}),
                        512,
                        IpcSettings.defaults());
        assertTrue(job.reserveSlot("failed"));
        assertTrue(job.reserveSlot("active"));
        TaskGroupDeployment rejected = job.claim(new TaskGroupDeployment(deployment(11), "failed"));
        assertSame(rejected, job.claim(new TaskGroupDeployment(deployment(11), "failed")));
        job.complete(rejected, TaskDeployState.failed(new IllegalStateException("rejected")));
        TaskGroupDeployment next = job.claim(new TaskGroupDeployment(deployment(12), "active"));
        assertFalse(job.releaseSlot("failed"));
        assertFalse(job.releaseSlot("failed"));
        job.validate(next);
        assertTrue(job.releaseSlot("active"));
        assertFalse(job.isCurrent());
    }

    @Test
    void replacementIgnoresLateStatusAndMetricsFromThePreviousExecution() throws Exception {
        BlockingQueue<TaskExecutionState> events = new LinkedBlockingQueue<>();
        JobAllocation job =
                new JobAllocation(
                        1,
                        0,
                        new TaskGroupReports(events::add),
                        new WorkerOwnership(workerServer(), () -> {}),
                        512,
                        IpcSettings.defaults());
        assertTrue(job.reserveSlot("old"));
        assertTrue(job.reserveSlot("new"));
        TaskGroupDeployment first = job.claim(new TaskGroupDeployment(deployment(11), "old"));
        assertSame(first, job.claim(new TaskGroupDeployment(deployment(11), "old")));
        TaskGroupDeployment next = new TaskGroupDeployment(deployment(12), "new");
        assertThrows(IllegalStateException.class, () -> job.claim(next));

        // A fast task can finish before its deployment acknowledgement reaches the worker.
        TaskExecutionState finished = new TaskExecutionState(first.group, ExecutionState.FINISHED);
        job.onStatus(first.id, finished);
        assertTrue(events.isEmpty());
        job.complete(first, TaskDeployState.success());
        TaskExecutionState finishedReport = events.poll(5, TimeUnit.SECONDS);
        assertNotNull(finishedReport);
        assertEquals(first.id, finishedReport.getExecutionId());
        assertEquals(finished.getExecutionState(), finishedReport.getExecutionState());
        assertSame(next, job.claim(next));
        job.complete(next, TaskDeployState.success());
        assertFalse(job.releaseSlot("old"));
        assertThrows(IllegalStateException.class, () -> job.validate(first));

        TaskLocation task = new TaskLocation(next.group, 1, 0);
        SeaTunnelMetricsContext current = mock(SeaTunnelMetricsContext.class);
        TaskMetricsReport finalReport =
                new TaskMetricsReport(
                        Map.of(task, current), Map.of(task, "new"), Map.of(next.group, next.id));
        job.onMetrics(finalReport, true);
        TaskMetricsReport delayed =
                new TaskMetricsReport(
                        Map.of(task, mock(SeaTunnelMetricsContext.class)),
                        Map.of(task, "delayed"),
                        Map.of(next.group, next.id));
        job.onMetrics(delayed, false);
        job.onMetrics(
                new TaskMetricsReport(
                        Map.of(task, mock(SeaTunnelMetricsContext.class)),
                        Map.of(task, "old"),
                        Map.of(first.group, first.id)),
                true);
        job.onStatus(first.id, new TaskExecutionState(first.group, ExecutionState.FAILED));
        Map<TaskLocation, SeaTunnelMetricsContext> collected = new HashMap<>();
        Map<TaskLocation, String> names = new HashMap<>();
        job.collectMetrics(collected, names);
        assertSame(current, collected.get(task));
        assertEquals("new", names.get(task));
        assertTrue(job.isActive(next.group));
        assertTrue(events.isEmpty());
        TaskExecutionState canceled = new TaskExecutionState(next.group, ExecutionState.CANCELED);
        job.onStatus(next.id, canceled);
        TaskExecutionState canceledReport = events.poll(5, TimeUnit.SECONDS);
        assertNotNull(canceledReport);
        assertEquals(next.id, canceledReport.getExecutionId());
        assertEquals(canceled.getExecutionState(), canceledReport.getExecutionState());
        assertTrue(job.releaseSlot("new"));
    }

    @Test
    void lateCleanupOfFinishedAttemptCannotRemoveTheNewExecution() throws Exception {
        JobAllocation job =
                new JobAllocation(
                        1,
                        0,
                        new TaskGroupReports(event -> {}),
                        new WorkerOwnership(workerServer(), () -> {}),
                        512,
                        IpcSettings.defaults());
        TaskIpcAdapter adapter = mock(TaskIpcAdapter.class);
        job.ready.complete(adapter);
        assertTrue(job.reserveSlot("old"));
        TaskGroupDeployment old = job.claim(new TaskGroupDeployment(deployment(11), "old"));
        job.complete(old, TaskDeployState.success());
        job.onStatus(old.id, new TaskExecutionState(old.group, ExecutionState.FINISHED));
        assertFalse(job.releaseSlot("old"));
        TaskGroupDeployment replacement = new TaskGroupDeployment(deployment(12), "new");
        // The new execution starts while the previous CLEAN is waiting for its reply.
        doAnswer(
                        call -> {
                            assertTrue(job.reserveSlot("new"));
                            job.claim(replacement);
                            job.complete(replacement, TaskDeployState.success());
                            return null;
                        })
                .when(adapter)
                .clean(old.group, old.id);
        assertFalse(job.clean(old.group));
        assertFalse(job.clean(old.group));
        assertFalse(job.releaseSlot("old"));
        assertTrue(job.isActive(replacement.group));
        job.validate(replacement);
        verify(adapter).clean(old.group, old.id);
        verify(adapter, never()).clean(replacement.group, replacement.id);
    }

    @Test
    void failingCleanupExpiresOnlyItsOwnLeaseAndPreservesTheWriterError() throws Exception {
        BlockingQueue<TaskExecutionState> reports = new LinkedBlockingQueue<>();
        JobAllocation job =
                new JobAllocation(
                        1,
                        0,
                        new TaskGroupReports(reports::add),
                        new WorkerOwnership(workerServer(), () -> {}),
                        512,
                        IpcSettings.defaults());
        assertTrue(job.reserveSlot("assigned"));
        TaskGroupDeployment attempt =
                job.claim(new TaskGroupDeployment(deployment(11), "assigned"));
        attempt.dispatched = true;
        job.complete(attempt, TaskDeployState.success());
        assertTrue(job.reserveSlot("enumerator"));
        TaskGroupImmutableInformation info = deployment(13);
        info.setTaskGroupLocation(new TaskGroupLocation(1, 1, 2));
        TaskGroupDeployment sibling = job.claim(new TaskGroupDeployment(info, "enumerator"));
        sibling.dispatched = true;
        job.complete(sibling, TaskDeployState.success());
        TaskExecutionState failure =
                new TaskExecutionState(attempt.group, ExecutionState.FAILING, "writer failed");
        job.onStatus(12, failure);
        assertFalse(
                attempt.cleanupExpired(System.nanoTime() + JobAllocation.CLEANUP_GRACE.toNanos()));
        attempt.beginCleanup(
                "writer failed", System.nanoTime() - JobAllocation.CLEANUP_GRACE.toNanos());
        job.onStatus(11, failure);
        assertTrue(reports.isEmpty());
        assertFalse(job.renewOwnership());
        job.exited(new IllegalStateException("process exited"));
        // The master can observe either group first. Both must carry the original failure.
        Map<TaskGroupLocation, String> failures = new HashMap<>();
        for (int i = 0; i < 2; i++) {
            TaskExecutionState terminal = reports.poll(5, TimeUnit.SECONDS);
            assertNotNull(terminal);
            assertEquals(ExecutionState.FAILED, terminal.getExecutionState());
            failures.put(terminal.getTaskGroupLocation(), terminal.getThrowableMsg());
        }
        assertEquals("writer failed", failures.get(attempt.group));
        String diagnostics = failures.get(sibling.group);
        assertNotNull(diagnostics);
        assertTrue(diagnostics.contains(attempt.group.toString()));
        assertTrue(diagnostics.contains("writer failed"));
        assertTrue(diagnostics.contains("process exited"));
    }

    @Test
    void revokedSlotRejectsAnInFlightDeploymentAndPreventsNewAssignments() throws Exception {
        JobAllocation job =
                new JobAllocation(
                        1,
                        0,
                        new TaskGroupReports(event -> {}),
                        new WorkerOwnership(workerServer(), () -> {}),
                        512,
                        IpcSettings.defaults());
        assertTrue(job.reserveSlot("active"));
        assertTrue(job.reserveSlot("reserved"));
        TaskGroupDeployment attempt = job.claim(new TaskGroupDeployment(deployment(11), "active"));
        job.validate(attempt);
        assertTrue(job.releaseSlot("active"));
        assertFalse(job.isCurrent());
        assertFalse(job.reserveSlot("late"));
        assertThrows(IllegalStateException.class, () -> job.validate(attempt));
        assertThrows(
                IllegalStateException.class,
                () -> job.claim(new TaskGroupDeployment(deployment(12), "reserved")));
        assertFalse(job.exited(new IllegalStateException("slot revoked")));
        assertTrue(job.releaseSlot("reserved"));
    }

    private static TaskGroupImmutableInformation deployment(long executionId) {
        TaskGroupImmutableInformation info = new TaskGroupImmutableInformation();
        info.setJobId(1);
        info.setExecutionId(executionId);
        info.setTaskGroupLocation(new TaskGroupLocation(1, 1, 1));
        return info;
    }

    @Test
    void oneJvmPerJobReusesTheExecutorAndContainsAnUnexpectedExit(@TempDir Path output)
            throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        SeaTunnelServer server = workerServer();
        NodeEngineImpl node = server.getNodeEngine();
        SeaTunnelConfig config = server.getSeaTunnelConfig();
        config.getEngineConfig().setJobProcessHeapMb(192);
        config.getEngineConfig().setJobProcessLimit(2);
        when(node.getSerializationService()).thenReturn(serializer);
        BlockingQueue<TaskExecutionState> events = new LinkedBlockingQueue<>();
        ProcessResourceManagerDriver driver =
                spy(new ProcessResourceManagerDriver(config.getEngineConfig(), serializer, 5801));
        ProcessResourceManager manager = new ProcessResourceManager(server, driver, events::add);
        WorkerTaskExecutionService tasks = new WorkerTaskExecutionService(server, manager);
        try {
            manager.init();
            assertTrue(manager.reserveSlot(11, "a"));
            assertTrue(manager.reserveSlot(11, "b"));
            assertTrue(manager.reserveSlot(22, "c"));
            TaskGroupImmutableInformation a = group(serializer, output, 11, 1);
            Data serialized = serializer.toData(a);
            TaskGroupImmutableInformation decoded = serializer.toObject(serialized);
            assertEquals(a.getExecutionId(), decoded.getExecutionId());
            assertFalse(tasks.deployTask(a).isSuccess());
            assertFalse(tasks.deployTask(serialized, "expired").isSuccess());
            TaskGroupImmutableInformation b = group(serializer, output, 11, 2);
            TaskGroupImmutableInformation c = group(serializer, output, 22, 3);
            CompletableFuture<TaskDeployState> first =
                    CompletableFuture.supplyAsync(() -> tasks.deployTask(serialized, "a"));
            checkDeployed(tasks.deployTask(b, "b"));
            checkDeployed(first.get(30, TimeUnit.SECONDS));
            checkDeployed(tasks.deployTask(a, "a"));
            assertFalse(tasks.deployTask(serialized, "b").isSuccess());
            assertThrows(IllegalStateException.class, () -> manager.deploy(a, "b"));
            checkDeployed(manager.deploy(c, "c"));
            long firstPid = pid(output, 1);
            assertEquals(firstPid, pid(output, 2));
            long otherPid = pid(output, 3);
            assertNotEquals(firstPid, otherPid);
            assertNotEquals(ProcessHandle.current().pid(), firstPid);
            manager.cancel(a.getTaskGroupLocation(), a.getExecutionId());
            TaskExecutionState cancelled = events.poll(20, TimeUnit.SECONDS);
            assertNotNull(cancelled);
            assertEquals(ExecutionState.CANCELED, cancelled.getExecutionState());
            manager.clean(a.getTaskGroupLocation());
            manager.releaseSlot(11, "a");
            ProcessHandle child = ProcessHandle.of(firstPid).orElseThrow();
            assertEquals(ProcessHandle.current().pid(), child.parent().orElseThrow().pid());
            assertTrue(child.destroyForcibly());
            TaskExecutionState failed = events.poll(20, TimeUnit.SECONDS);
            assertNotNull(failed);
            assertEquals(b.getTaskGroupLocation(), failed.getTaskGroupLocation());
            assertEquals(ExecutionState.FAILED, failed.getExecutionState());
            assertTrue(manager.isActive(c.getTaskGroupLocation()));
            ProcessHandle other = ProcessHandle.of(otherPid).orElseThrow();
            assertTrue(other.isAlive());
            manager.cancel(c.getTaskGroupLocation(), c.getExecutionId());
            assertNotNull(events.poll(20, TimeUnit.SECONDS));
            manager.releaseSlot(22, "c");
            other.onExit().get(10, TimeUnit.SECONDS);
            assertFalse(other.isAlive());
            manager.releaseSlot(11, "b");
            assertTrue(manager.reserveSlot(22, "restored"));
            checkDeployed(manager.deploy(group(serializer, output, 22, 4), "restored"));
            ProcessHandle restored = ProcessHandle.of(pid(output, 4)).orElseThrow();
            assertTrue(manager.reserveSlot(33, "finished"));
            checkDeployed(manager.deploy(group(serializer, output, 33, 5, true), "finished"));
            TaskExecutionState finished = events.poll(20, TimeUnit.SECONDS);
            assertNotNull(finished);
            assertEquals(ExecutionState.FINISHED, finished.getExecutionState());
            ProcessHandle retained = ProcessHandle.of(pid(output, 5)).orElseThrow();
            manager.releaseSlot(33, "finished");
            assertTrue(retained.isAlive());
            assertFalse(manager.reserveSlot(44, "over-limit"));
            assertFalse(manager.reserveSlot(33, "wrong-heap", 128));
            manager.clean(finished.getTaskGroupLocation());
            assertFalse(retained.isAlive());
            ArgumentCaptor<TaskExecutorProcess> released =
                    ArgumentCaptor.forClass(TaskExecutorProcess.class);
            verify(driver, atLeastOnce()).releaseWorker(released.capture());
            TaskExecutorProcess previous = released.getValue();
            assertEquals(retained.pid(), previous.getProcess().pid());
            assertTrue(manager.reserveSlot(33, "replacement", 128));
            manager.releaseSlot(33, "finished");
            TaskGroupImmutableInformation replacement = group(serializer, output, 33, 6);
            replacement.setTaskGroupLocation(finished.getTaskGroupLocation());
            checkDeployed(manager.deploy(replacement, "replacement"));
            manager.onWorkerTerminated(previous, "late exit of the previous process");
            manager.clean(finished.getTaskGroupLocation());
            assertTrue(manager.isActive(replacement.getTaskGroupLocation()));
            assertTrue(ProcessHandle.of(pid(output, 6)).orElseThrow().isAlive());
            assertFalse(manager.reserveSlot(44, "over-limit"));
            manager.close();
            assertFalse(restored.isAlive());
            assertFalse(manager.reserveSlot(33, "after-close"));
        } finally {
            tasks.shutdown();
            serializer.dispose();
        }
    }

    private static void checkDeployed(TaskDeployState result) {
        assertTrue(result.isSuccess(), result.getThrowableMsg());
    }

    private static long pid(Path output, int id) throws Exception {
        Path marker = output.resolve(String.valueOf(id));
        await().atMost(20, TimeUnit.SECONDS)
                .until(() -> Files.exists(marker) && Files.size(marker) > 0);
        return Long.parseLong(Files.readString(marker));
    }

    private static TaskGroupImmutableInformation group(
            InternalSerializationService serializer, Path output, long job, int id) {
        return group(serializer, output, job, id, false);
    }

    private static TaskGroupImmutableInformation group(
            InternalSerializationService serializer,
            Path output,
            long job,
            int id,
            boolean bounded) {
        Task task = new ProbeTask(output.resolve(String.valueOf(id)).toString(), bounded);
        return new TaskGroupImmutableInformation(
                job,
                id,
                TaskGroupType.DEFAULT,
                new TaskGroupLocation(job, 1, id),
                "probe",
                List.of(serializer.toData(task)),
                List.of(Set.of()),
                List.of(Set.of()));
    }

    /** The marker is written only after proving that this task has no cluster membership. */
    private static final class ProbeTask implements Task {
        private static final long serialVersionUID = 1L;
        private final String marker;
        private transient TaskExecutionContext context;

        private final boolean bounded;

        ProbeTask(String marker, boolean bounded) {
            this.marker = marker;
            this.bounded = bounded;
        }

        @Override
        public void setTaskExecutionContext(TaskExecutionContext context) {
            this.context = context;
        }

        @Override
        public ProgressState call() throws Exception {
            if (context.getTaskExecutionService().getNodeEngine() != null
                    || !Hazelcast.getAllHazelcastInstances().isEmpty()) {
                throw new IllegalStateException("Child joined a cluster");
            }
            if (Runtime.getRuntime().maxMemory() > 192L * 1024 * 1024) {
                throw new IllegalStateException("The worker heap limit was not applied");
            }
            Files.writeString(Path.of(marker), Long.toString(ProcessHandle.current().pid()));
            if (!bounded) {
                new CountDownLatch(1).await();
            }
            return ProgressState.DONE;
        }

        @Override
        public Long getTaskID() {
            return 1L;
        }
    }
}
