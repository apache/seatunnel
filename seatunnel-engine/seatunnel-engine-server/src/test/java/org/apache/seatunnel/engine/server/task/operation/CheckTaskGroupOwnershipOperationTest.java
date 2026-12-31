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

package org.apache.seatunnel.engine.server.task.operation;

import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;
import org.apache.seatunnel.engine.server.master.ownership.TaskGroupOwnershipChecker;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.internal.serialization.impl.HeapData;
import com.hazelcast.spi.impl.operationservice.OperationAccessor;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.seatunnel.engine.server.master.ownership.OwnershipStatus.OWNED;
import static org.apache.seatunnel.engine.server.master.ownership.OwnershipStatus.RETRYABLE;
import static org.apache.seatunnel.engine.server.master.ownership.OwnershipStatus.REVOKED;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CheckTaskGroupOwnershipOperationTest {

    private static final UUID MEMBER = UUID.randomUUID();

    private static OwnershipClaim claim(long job, int pipeline, long group) {
        return new OwnershipClaim(
                new TaskGroupLocation(job, pipeline, group), "grant-" + group, group, false);
    }

    @Test
    void batchesPerPipelineAndSerializesCompactly() throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        Address worker = new Address("127.0.0.1", 5801);
        OwnershipClaim g1 = claim(10L, 1, 1L);
        OwnershipClaim g2 = new OwnershipClaim(g1.getLocation(), "replacement", 12L, false);
        OwnershipClaim g3 = claim(10L, 2, 1L).forCallback();
        OwnershipClaim missingJob = claim(99L, 1, 1L);

        CheckTaskGroupOwnershipOperation original =
                new CheckTaskGroupOwnershipOperation(List.of(g1, g2, g3, missingJob));
        Data data = serializer.toData(original);
        CheckTaskGroupOwnershipOperation op = serializer.toObject(data);

        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        CoordinatorService coordinator = Mockito.mock(CoordinatorService.class);
        JobMaster jobMaster = Mockito.mock(JobMaster.class);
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
        when(coordinator.isJobRestoreInProgress()).thenReturn(false);
        when(coordinator.getJobMaster(10L)).thenReturn(jobMaster);
        when(coordinator.getJobMaster(99L)).thenReturn(null);
        when(jobMaster.checkTaskGroupOwnership(eq(1), any(), eq(worker), eq(MEMBER)))
                .thenReturn(Map.of(g1, OWNED));
        when(jobMaster.checkTaskGroupOwnership(eq(2), any(), eq(worker), eq(MEMBER)))
                .thenReturn(Map.of(g3, OWNED));

        op.setService(server);
        OperationAccessor.setCallerAddress(op, worker);
        op.setCallerUuid(MEMBER);
        op.run();

        assertArrayEquals(new byte[] {OWNED, REVOKED, OWNED, REVOKED}, (byte[]) op.getResponse());
        // Exactly one lookup per pipeline even though pipeline 1 had two groups.
        verify(jobMaster, times(1)).checkTaskGroupOwnership(eq(1), any(), eq(worker), eq(MEMBER));
        verify(jobMaster, times(1)).checkTaskGroupOwnership(eq(2), any(), eq(worker), eq(MEMBER));
        verify(coordinator, times(1)).getJobMaster(10L);
        verify(coordinator, times(1)).getJobMaster(99L);
    }

    @Test
    void restoreFinishingBetweenLookupAndDecisionCannotRevokeAHealthyChild() throws Exception {
        Address worker = new Address("127.0.0.1", 5801);
        OwnershipClaim group = claim(71L, 1, 1L);
        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        CoordinatorService coordinator = Mockito.mock(CoordinatorService.class);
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
        AtomicBoolean restoring = new AtomicBoolean(true);
        when(coordinator.isJobRestoreInProgress()).thenAnswer(call -> restoring.get());
        when(coordinator.getJobMaster(71L))
                .thenAnswer(
                        call -> {
                            // The lookup missed the job just before recovery published it and
                            // finished.
                            restoring.set(false);
                            return null;
                        });
        CheckTaskGroupOwnershipOperation op = new CheckTaskGroupOwnershipOperation(List.of(group));
        op.setService(server);
        OperationAccessor.setCallerAddress(op, worker);
        op.setCallerUuid(MEMBER);
        op.run();
        assertFalse(restoring.get());
        assertArrayEquals(new byte[] {RETRYABLE}, (byte[]) op.getResponse());
    }

    @Test
    void returnsRetryableDuringMasterRecoveryAndRevokedAfterwards() throws Exception {
        Address worker = new Address("127.0.0.1", 5801);
        OwnershipClaim restoringJob = claim(50L, 1, 1L);
        OwnershipClaim revokedJob = claim(60L, 1, 1L);

        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        CoordinatorService coordinator = Mockito.mock(CoordinatorService.class);
        JobMaster revokedMaster = Mockito.mock(JobMaster.class);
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
        when(coordinator.getJobMaster(50L)).thenReturn(null);
        when(coordinator.getJobMaster(60L)).thenReturn(revokedMaster);
        when(revokedMaster.checkTaskGroupOwnership(eq(1), any(), eq(worker), eq(MEMBER)))
                .thenReturn(Map.of());

        // While master switch restoration is in progress, missing job is RETRYABLE, while a
        // resolved job whose slot was reassigned is immediately REVOKED.
        when(coordinator.isJobRestoreInProgress()).thenReturn(true);
        CheckTaskGroupOwnershipOperation duringRestore =
                new CheckTaskGroupOwnershipOperation(List.of(restoringJob, revokedJob));
        duringRestore.setService(server);
        OperationAccessor.setCallerAddress(duringRestore, worker);
        duringRestore.setCallerUuid(MEMBER);
        duringRestore.run();
        assertArrayEquals(new byte[] {RETRYABLE, REVOKED}, (byte[]) duringRestore.getResponse());

        // Once restoration finishes, an absent job is definitively REVOKED.
        when(coordinator.isJobRestoreInProgress()).thenReturn(false);
        CheckTaskGroupOwnershipOperation afterRestore =
                new CheckTaskGroupOwnershipOperation(List.of(restoringJob, revokedJob));
        afterRestore.setService(server);
        OperationAccessor.setCallerAddress(afterRestore, worker);
        afterRestore.setCallerUuid(MEMBER);
        afterRestore.run();
        assertArrayEquals(new byte[] {REVOKED, REVOKED}, (byte[]) afterRestore.getResponse());
    }

    @Test
    void oneFailingJobDoesNotPoisonHealthyJobsInSameBatch() throws Exception {
        Address worker = new Address("127.0.0.1", 5801);
        OwnershipClaim brokenP1 = claim(10L, 1, 1L);
        OwnershipClaim brokenP2 = claim(10L, 2, 1L);
        OwnershipClaim healthy = claim(20L, 1, 1L);

        CheckTaskGroupOwnershipOperation op =
                new CheckTaskGroupOwnershipOperation(List.of(brokenP1, brokenP2, healthy));
        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        CoordinatorService coordinator = Mockito.mock(CoordinatorService.class);
        JobMaster healthyMaster = Mockito.mock(JobMaster.class);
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
        when(coordinator.isJobRestoreInProgress()).thenReturn(false);
        when(coordinator.getJobMaster(10L))
                .thenThrow(new IllegalStateException("IMap unavailable"));
        when(coordinator.getJobMaster(20L)).thenReturn(healthyMaster);
        when(healthyMaster.checkTaskGroupOwnership(eq(1), any(), eq(worker), eq(MEMBER)))
                .thenReturn(Map.of(healthy, OWNED));

        op.setService(server);
        OperationAccessor.setCallerAddress(op, worker);
        op.setCallerUuid(MEMBER);
        op.run();

        assertArrayEquals(new byte[] {RETRYABLE, RETRYABLE, OWNED}, (byte[]) op.getResponse());
        verify(coordinator, times(1)).getJobMaster(10L);
        verify(coordinator, times(1)).getJobMaster(20L);
    }

    @Test
    void rejectsMalformedBatchSize() {
        InternalSerializationService serializer =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        byte[] validEmpty =
                serializer.toData(new CheckTaskGroupOwnershipOperation(List.of())).toByteArray();
        for (int badSize : new int[] {-1, 100_001}) {
            byte[] tampered = validEmpty.clone();
            int off = tampered.length - 4;
            tampered[off] = (byte) (badSize >>> 24);
            tampered[off + 1] = (byte) (badSize >>> 16);
            tampered[off + 2] = (byte) (badSize >>> 8);
            tampered[off + 3] = (byte) badSize;
            Data data = new HeapData(tampered);
            RuntimeException ex =
                    assertThrows(RuntimeException.class, () -> serializer.toObject(data));
            assertTrue(ex.getCause() instanceof IOException);
        }
    }
}
