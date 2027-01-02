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

package org.apache.seatunnel.engine.server.observability.election;

import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.ElectionEvent;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.ElectionEventType;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.ElectionOverviewSnapshot;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.FailureReasonCode;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.OperationStatus;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.internal.cluster.impl.ClusterServiceImpl;

import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

class ElectionMonitorServiceTest {

    @Test
    void shouldCountActiveAndTotalMasterNodesExcludingLiteWorkers() throws Exception {
        Node node = Mockito.mock(Node.class);
        ClusterServiceImpl clusterService = Mockito.mock(ClusterServiceImpl.class);
        Member master1 = Mockito.mock(Member.class);
        Member master2 = Mockito.mock(Member.class);
        Member master3 = Mockito.mock(Member.class);
        Member worker1 = Mockito.mock(Member.class);
        Mockito.when(master1.isLiteMember()).thenReturn(false);
        Mockito.when(master2.isLiteMember()).thenReturn(false);
        Mockito.when(master3.isLiteMember()).thenReturn(false);
        Mockito.when(worker1.isLiteMember()).thenReturn(true);

        Set<Member> members =
                new LinkedHashSet<>(Arrays.asList(master1, master2, master3, worker1));
        Address masterAddr = Address.createUnresolvedAddress("seatunnel-master-0.invalid", 5801);
        Mockito.when(node.getClusterService()).thenReturn(clusterService);
        Mockito.when(clusterService.getMembers()).thenReturn(members);
        Mockito.when(node.getMasterAddress()).thenReturn(masterAddr);

        AtomicBoolean coordinatorActive = new AtomicBoolean(true);
        ElectionMonitorService service = new ElectionMonitorService(node, coordinatorActive::get);

        // Active master view
        Mockito.when(node.isMaster()).thenReturn(true);
        long before = System.currentTimeMillis();
        ElectionOverviewSnapshot masterView = service.getOverview();
        long after = System.currentTimeMillis();
        Assertions.assertTrue(
                masterView.getGeneratedAt() >= before && masterView.getGeneratedAt() <= after);
        Assertions.assertEquals(1, masterView.getActiveMasterCount());
        Assertions.assertEquals(3, masterView.getTotalMasterCount());
        Assertions.assertTrue(masterView.isCoordinatorActive());
        Assertions.assertEquals("seatunnel-master-0.invalid:5801", masterView.getMasterAddress());

        // Standby / worker view
        Mockito.when(node.isMaster()).thenReturn(false);
        coordinatorActive.set(false);
        ElectionOverviewSnapshot standbyView = service.getOverview();
        Assertions.assertEquals(0, standbyView.getActiveMasterCount());
        Assertions.assertEquals(3, standbyView.getTotalMasterCount());
        Assertions.assertFalse(standbyView.isCoordinatorActive());
        Assertions.assertEquals("seatunnel-master-0.invalid:5801", standbyView.getMasterAddress());
    }

    @Test
    void shouldTrackMasterChangesWithoutCountingInitialDiscovery() throws Exception {
        Node node = Mockito.mock(Node.class);
        ClusterServiceImpl clusterService = Mockito.mock(ClusterServiceImpl.class);
        Address masterOne = new Address("127.0.0.1", 5801);
        Address masterTwo = new Address("127.0.0.2", 5801);

        Mockito.when(node.getClusterService()).thenReturn(clusterService);
        Mockito.when(node.getMasterAddress()).thenReturn(null);

        ElectionMonitorService service = new ElectionMonitorService(node);

        // Initial discovery from null -> masterOne must not count as a master change
        Mockito.when(node.getMasterAddress()).thenReturn(masterOne);
        service.onMembershipChanged();
        Assertions.assertEquals(0L, service.getOverview().getMasterChanges());

        // Real transition masterOne -> masterTwo
        Mockito.when(node.getMasterAddress()).thenReturn(masterTwo);
        service.onMembershipChanged();
        ElectionOverviewSnapshot snapshot = service.getOverview();
        Assertions.assertEquals(1L, snapshot.getMasterChanges());
        List<ElectionEvent> events = service.getHistory(10, ElectionEventType.MASTER_CHANGED);
        Assertions.assertEquals(1, events.size());
        Assertions.assertEquals("127.0.0.1:5801", events.get(0).getPreviousMasterAddress());
        Assertions.assertEquals("127.0.0.2:5801", events.get(0).getMasterAddress());
    }

    @Test
    void shouldTrackActivationJobRestoreStepDownAndHistoryRingBuffer() throws Exception {
        Node node = Mockito.mock(Node.class);
        ClusterServiceImpl clusterService = Mockito.mock(ClusterServiceImpl.class);
        Address masterAddr = new Address("127.0.0.1", 5801);
        Mockito.when(node.getClusterService()).thenReturn(clusterService);
        Mockito.when(node.isMaster()).thenReturn(true);
        Mockito.when(node.getMasterAddress()).thenReturn(masterAddr);

        ElectionMonitorService service = new ElectionMonitorService(node, 3);

        // Activation in progress -> failed -> retry succeeded
        long gen1 = service.onActivationStarted(1_000L);
        ElectionOverviewSnapshot duringActivation = service.getOverview();
        Assertions.assertTrue(duringActivation.getInProgress().isActivating());
        Assertions.assertEquals(
                1_000L, duringActivation.getInProgress().getActivationStartTimestamp());

        service.onActivationFailed(
                gen1, 1_000L, 1_150L, new IllegalStateException("SENSITIVE_ACTIVATION_MARKER_123"));
        ElectionOverviewSnapshot afterFailure = service.getOverview();
        Assertions.assertFalse(afterFailure.getInProgress().isActivating());
        Assertions.assertEquals(
                OperationStatus.FAILED, afterFailure.getLatestActivation().getStatus());
        Assertions.assertEquals(150L, afterFailure.getLatestActivation().getDurationMillis());
        Assertions.assertEquals(
                FailureReasonCode.INTERNAL_ERROR,
                afterFailure.getLatestActivation().getFailureCode());
        Assertions.assertFalse(
                afterFailure
                        .getLatestActivation()
                        .getFailureReason()
                        .contains("SENSITIVE_ACTIVATION_MARKER_123"));

        long gen2 = service.onActivationStarted(2_000L);
        service.onActivationCompleted(gen2, 2_000L, 2_250L);

        // Job restore in progress -> completed
        service.onJobRestoreStarted(gen2, 2_260L);
        Assertions.assertTrue(service.getOverview().getInProgress().isJobRestoring());
        Assertions.assertEquals(
                2_260L, service.getOverview().getInProgress().getJobRestoreStartTimestamp());
        service.onJobRestoreCompleted(gen2, 2_260L, 2_860L, 5, 0);

        // Step down
        service.onSteppedDown(3_000L);

        ElectionOverviewSnapshot finalSnapshot = service.getOverview();
        Assertions.assertEquals(
                OperationStatus.SUCCEEDED, finalSnapshot.getLatestActivation().getStatus());
        Assertions.assertEquals(250L, finalSnapshot.getLatestActivation().getDurationMillis());
        Assertions.assertEquals(
                OperationStatus.COMPLETED, finalSnapshot.getLatestJobRestore().getStatus());
        Assertions.assertEquals(600L, finalSnapshot.getLatestJobRestore().getDurationMillis());
        Assertions.assertEquals(5, finalSnapshot.getLatestJobRestore().getRestoredJobCount());
        Assertions.assertEquals(0, finalSnapshot.getLatestJobRestore().getFailedJobCount());

        // Ring buffer maxHistorySize=3 keeps latest 3 events ordered latest-first
        Assertions.assertEquals(3, finalSnapshot.getHistory().size());
        Assertions.assertEquals(
                ElectionEventType.STEPPED_DOWN, finalSnapshot.getHistory().get(0).getEventType());
        Assertions.assertEquals(
                ElectionEventType.JOB_RESTORE_COMPLETED,
                finalSnapshot.getHistory().get(1).getEventType());
        Assertions.assertEquals(
                ElectionEventType.ACTIVATION_SUCCEEDED,
                finalSnapshot.getHistory().get(2).getEventType());

        // Filtering and limit validation
        List<ElectionEvent> restoreOnly =
                service.getHistory(5, ElectionEventType.JOB_RESTORE_COMPLETED);
        Assertions.assertEquals(1, restoreOnly.size());
        Assertions.assertThrows(IllegalArgumentException.class, () -> service.getHistory(0, null));
    }

    @Test
    void shouldDropStaleGenerationCallbacksAfterStepDownAndActivationFailure() {
        Node node = Mockito.mock(Node.class);
        ClusterServiceImpl clusterService = Mockito.mock(ClusterServiceImpl.class);
        Address masterAddr = Address.createUnresolvedAddress("127.0.0.1", 5801);
        Mockito.when(node.getClusterService()).thenReturn(clusterService);
        Mockito.when(node.isMaster()).thenReturn(true);
        Mockito.when(node.getMasterAddress()).thenReturn(masterAddr);

        ElectionMonitorService service = new ElectionMonitorService(node);

        // Step-down invalidates in-flight or late job-restore callbacks from the old generation.
        long gen1 = service.onActivationStarted(1_000L);
        service.onActivationCompleted(gen1, 1_000L, 1_100L);
        service.onJobRestoreStarted(gen1, 1_110L);
        service.onSteppedDown(1_200L);

        service.onJobRestoreStarted(gen1, 1_210L);
        service.onJobRestoreFailed(gen1, 1_110L, 1_220L, 0, 1, new InterruptedException("stop"));
        service.onJobRestoreCompleted(gen1, 1_110L, 1_230L, 2, 0);

        ElectionOverviewSnapshot afterStepDown = service.getOverview();
        Assertions.assertFalse(afterStepDown.getInProgress().isActivating());
        Assertions.assertFalse(afterStepDown.getInProgress().isJobRestoring());
        Assertions.assertNull(afterStepDown.getLatestJobRestore());
        Assertions.assertEquals(2, afterStepDown.getHistory().size());
        Assertions.assertEquals(
                ElectionEventType.STEPPED_DOWN, afterStepDown.getHistory().get(0).getEventType());
        Assertions.assertEquals(
                ElectionEventType.ACTIVATION_SUCCEEDED,
                afterStepDown.getHistory().get(1).getEventType());

        // Activation failure clears both activating and jobRestoring and invalidates stale
        // callbacks.
        long gen2 = service.onActivationStarted(2_000L);
        service.onJobRestoreStarted(gen2, 2_050L);
        service.onActivationFailed(
                gen2, 2_000L, 2_100L, new IllegalStateException("realtime metrics failed"));
        service.onJobRestoreFailed(gen2, 2_050L, 2_150L, 0, 0, new InterruptedException("aborted"));

        ElectionOverviewSnapshot afterFailedActivation = service.getOverview();
        Assertions.assertFalse(afterFailedActivation.getInProgress().isActivating());
        Assertions.assertFalse(afterFailedActivation.getInProgress().isJobRestoring());
        Assertions.assertNull(afterFailedActivation.getLatestJobRestore());
        Assertions.assertEquals(
                OperationStatus.FAILED, afterFailedActivation.getLatestActivation().getStatus());
        Assertions.assertEquals(
                ElectionEventType.ACTIVATION_FAILED,
                afterFailedActivation.getHistory().get(0).getEventType());
    }

    @Test
    void shouldRecordPartialAndFatalJobRestoreFailuresAndRejectInvalidMaxHistorySize() {
        Node node = Mockito.mock(Node.class);
        ClusterServiceImpl clusterService = Mockito.mock(ClusterServiceImpl.class);
        Address masterAddr = Address.createUnresolvedAddress("127.0.0.1", 5801);
        Mockito.when(node.getClusterService()).thenReturn(clusterService);
        Mockito.when(node.isMaster()).thenReturn(true);
        Mockito.when(node.getMasterAddress()).thenReturn(masterAddr);

        Assertions.assertThrows(
                IllegalArgumentException.class, () -> new ElectionMonitorService(node, 0));

        ElectionMonitorService service = new ElectionMonitorService(node);
        long gen = service.onActivationStarted(1_000L);
        service.onJobRestoreStarted(gen, 1_010L);
        service.onJobRestoreCompleted(gen, 1_010L, 1_310L, 2, 1);

        ElectionOverviewSnapshot partialFailure = service.getOverview();
        Assertions.assertEquals(
                OperationStatus.FAILED, partialFailure.getLatestJobRestore().getStatus());
        Assertions.assertEquals(2, partialFailure.getLatestJobRestore().getRestoredJobCount());
        Assertions.assertEquals(1, partialFailure.getLatestJobRestore().getFailedJobCount());
        Assertions.assertEquals(
                FailureReasonCode.PARTIAL_JOB_RESTORE_FAILURE,
                partialFailure.getLatestJobRestore().getFailureCode());
        Assertions.assertTrue(
                partialFailure
                        .getLatestJobRestore()
                        .getFailureReason()
                        .contains("1 job(s) failed"));
        Assertions.assertEquals(
                ElectionEventType.JOB_RESTORE_FAILED,
                partialFailure.getHistory().get(0).getEventType());

        service.onJobRestoreStarted(gen, 2_000L);
        service.onJobRestoreFailed(
                gen,
                2_000L,
                2_500L,
                1,
                2,
                new SyntheticConnectorFailureException(
                        "jdbc:mysql://secret-host:3306/db?password=SENSITIVE_TOKEN_XYZ_98765"));

        ElectionOverviewSnapshot fatalFailure = service.getOverview();
        Assertions.assertEquals(
                OperationStatus.FAILED, fatalFailure.getLatestJobRestore().getStatus());
        Assertions.assertEquals(1, fatalFailure.getLatestJobRestore().getRestoredJobCount());
        Assertions.assertEquals(2, fatalFailure.getLatestJobRestore().getFailedJobCount());
        Assertions.assertEquals(
                FailureReasonCode.INTERNAL_ERROR,
                fatalFailure.getLatestJobRestore().getFailureCode());
        Assertions.assertFalse(
                fatalFailure
                        .getLatestJobRestore()
                        .getFailureReason()
                        .contains("SENSITIVE_TOKEN_XYZ_98765"));
        Assertions.assertFalse(
                fatalFailure
                        .getLatestJobRestore()
                        .getFailureReason()
                        .contains("SyntheticConnectorFailureException"));
        Assertions.assertEquals(
                ElectionEventType.JOB_RESTORE_FAILED,
                fatalFailure.getHistory().get(0).getEventType());
        Assertions.assertEquals(
                FailureReasonCode.INTERNAL_ERROR,
                fatalFailure.getHistory().get(0).getFailureCode());

        // Classify well-known timeout, interrupt, and cluster availability exceptions safely.
        long gen2 = service.onActivationStarted(3_000L);
        service.onActivationFailed(
                gen2,
                3_000L,
                3_100L,
                new CompletionException(new TimeoutException("SENSITIVE_TIMEOUT_TOKEN")));
        Assertions.assertEquals(
                FailureReasonCode.TIMEOUT,
                service.getOverview().getLatestActivation().getFailureCode());
        Assertions.assertFalse(
                service.getOverview()
                        .getLatestActivation()
                        .getFailureReason()
                        .contains("SENSITIVE_TIMEOUT_TOKEN"));

        long gen3 = service.onActivationStarted(4_000L);
        service.onActivationFailed(
                gen3, 4_000L, 4_100L, new HazelcastInstanceNotActiveException("SECRET_NODE_INFO"));
        Assertions.assertEquals(
                FailureReasonCode.CLUSTER_UNAVAILABLE,
                service.getOverview().getLatestActivation().getFailureCode());
        Assertions.assertFalse(
                service.getOverview()
                        .getLatestActivation()
                        .getFailureReason()
                        .contains("SECRET_NODE_INFO"));

        long gen4 = service.onActivationStarted(5_000L);
        service.onJobRestoreStarted(gen4, 5_010L);
        service.onJobRestoreFailed(
                gen4, 5_010L, 5_050L, 0, 1, new InterruptedException("SECRET_INTERRUPT_DETAIL"));
        Assertions.assertEquals(
                FailureReasonCode.INTERRUPTED,
                service.getOverview().getLatestJobRestore().getFailureCode());
        Assertions.assertFalse(
                service.getOverview()
                        .getLatestJobRestore()
                        .getFailureReason()
                        .contains("SECRET_INTERRUPT_DETAIL"));
    }

    private static final class SyntheticConnectorFailureException extends RuntimeException {
        private SyntheticConnectorFailureException(String message) {
            super(message);
        }
    }
}
