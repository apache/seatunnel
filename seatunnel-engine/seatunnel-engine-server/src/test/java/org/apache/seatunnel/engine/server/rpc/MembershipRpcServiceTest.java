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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.engine.cluster.exception.ClusterException;
import org.apache.seatunnel.engine.cluster.lease.WorkerLeaseConfig;
import org.apache.seatunnel.engine.cluster.lease.WorkerLeaseManager;
import org.apache.seatunnel.engine.cluster.lease.WorkerRegistrationService;
import org.apache.seatunnel.engine.cluster.rpc.InMemoryRpcDispatcher;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class MembershipRpcServiceTest {

    private InMemoryRpcDispatcher dispatcher;
    private WorkerLeaseManager leaseManager;

    @BeforeEach
    void setUp() {
        dispatcher = new InMemoryRpcDispatcher();
        leaseManager = new WorkerLeaseManager(new WorkerLeaseConfig(60_000L, 0.8d, 2, 1_000L));
        MembershipRpcService.register(dispatcher, new LeaseBackedService(leaseManager));
    }

    @Test
    void registerAndHeartbeatReachTheLeaseManager() {
        byte[] registerRequest =
                MembershipRpc.encodeRegisterWorkerRequest("worker-1", "process-1", "host:5804");
        MembershipRpc.RegisterWorkerRequest decoded =
                MembershipRpc.decodeRegisterWorkerRequest(registerRequest);
        Assertions.assertEquals("worker-1", decoded.getWorkerId());
        Assertions.assertEquals("process-1", decoded.getProcessInstanceId());
        Assertions.assertEquals("host:5804", decoded.getAddress());

        MembershipRpc.RegisterWorkerResponse registered =
                MembershipRpc.decodeRegisterWorkerResponse(
                        dispatcher.invoke(MembershipRpc.REGISTER_WORKER, registerRequest));
        Assertions.assertTrue(registered.isAccepted());
        Assertions.assertEquals("worker-1", registered.getWorkerId());
        Assertions.assertTrue(registered.getEpoch() > 0);
        Assertions.assertNull(registered.getReplacedProcessInstanceId());

        byte[] heartbeatRequest =
                MembershipRpc.encodeHeartbeatRequest(
                        "worker-1", "process-1", registered.getEpoch());
        MembershipRpc.HeartbeatRequest heartbeat =
                MembershipRpc.decodeHeartbeatRequest(heartbeatRequest);
        Assertions.assertEquals(registered.getEpoch(), heartbeat.getEpoch());

        MembershipRpc.HeartbeatResponse renewed =
                MembershipRpc.decodeHeartbeatResponse(
                        dispatcher.invoke(MembershipRpc.WORKER_HEARTBEAT, heartbeatRequest));
        Assertions.assertTrue(renewed.isAccepted());
        Assertions.assertEquals(registered.getEpoch(), renewed.getCurrentEpoch());
        Assertions.assertNull(renewed.getRejectionReason());
    }

    @Test
    void aStaleEpochIsRejectedWithTheCurrentOne() {
        long epoch = register("worker-1", "process-1");

        MembershipRpc.HeartbeatResponse stale =
                MembershipRpc.decodeHeartbeatResponse(
                        dispatcher.invoke(
                                MembershipRpc.WORKER_HEARTBEAT,
                                MembershipRpc.encodeHeartbeatRequest(
                                        "worker-1", "process-1", epoch - 1)));

        Assertions.assertFalse(stale.isAccepted());
        Assertions.assertEquals(epoch, stale.getCurrentEpoch());
        Assertions.assertNotNull(stale.getRejectionReason());
    }

    @Test
    void aNewProcessSupersedesThePreviousOne() {
        long firstEpoch = register("worker-1", "process-1");

        MembershipRpc.RegisterWorkerResponse replaced =
                MembershipRpc.decodeRegisterWorkerResponse(
                        dispatcher.invoke(
                                MembershipRpc.REGISTER_WORKER,
                                MembershipRpc.encodeRegisterWorkerRequest(
                                        "worker-1", "process-2", "host:5804")));

        Assertions.assertTrue(replaced.isAccepted());
        Assertions.assertTrue(replaced.getEpoch() > firstEpoch);
        Assertions.assertEquals("process-1", replaced.getReplacedProcessInstanceId());
    }

    @Test
    void aMalformedFrameIsRejected() {
        Assertions.assertThrows(
                ClusterException.class,
                () -> MembershipRpc.decodeRegisterWorkerRequest(new byte[] {0, 0, 0, 0, 1}));
    }

    @Test
    void unregisterRemovesBothMethods() {
        MembershipRpcService.unregister(dispatcher);

        Assertions.assertFalse(dispatcher.handler(MembershipRpc.REGISTER_WORKER).isPresent());
        Assertions.assertFalse(dispatcher.handler(MembershipRpc.WORKER_HEARTBEAT).isPresent());
    }

    private long register(String workerId, String processInstanceId) {
        return MembershipRpc.decodeRegisterWorkerResponse(
                        dispatcher.invoke(
                                MembershipRpc.REGISTER_WORKER,
                                MembershipRpc.encodeRegisterWorkerRequest(
                                        workerId, processInstanceId, "host:5804")))
                .getEpoch();
    }

    private static final class LeaseBackedService implements WorkerRegistrationService {

        private final WorkerLeaseManager leaseManager;

        private LeaseBackedService(WorkerLeaseManager leaseManager) {
            this.leaseManager = leaseManager;
        }

        @Override
        public WorkerLeaseManager.RegistrationResult registerWorker(
                String workerId, String processInstanceId, String address) {
            return leaseManager.register(workerId, processInstanceId, address);
        }

        @Override
        public WorkerLeaseManager.HeartbeatResult heartbeat(
                String workerId, String processInstanceId, long epoch) {
            return leaseManager.heartbeat(workerId, processInstanceId, epoch);
        }
    }
}
