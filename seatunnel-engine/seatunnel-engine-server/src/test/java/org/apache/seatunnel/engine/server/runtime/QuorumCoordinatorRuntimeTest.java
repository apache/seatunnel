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

package org.apache.seatunnel.engine.server.runtime;

import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.membership.WorkerMember;
import org.apache.seatunnel.engine.cluster.membership.WorkerMembership;
import org.apache.seatunnel.engine.cluster.membership.WorkerMembershipListener;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.rpc.RpcOperation;
import org.apache.seatunnel.engine.server.rpc.WorkerRpcTransport;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupIsExecutingOperation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

class QuorumCoordinatorRuntimeTest {

    private static final WorkerMember WORKER_ONE =
            new WorkerMember("worker-1", "127.0.0.1:15811", "instance-1");
    private static final WorkerMember WORKER_TWO =
            new WorkerMember("worker-2", "127.0.0.1:15812", "instance-2");

    @Test
    void membersFollowTheWorkerLeases() throws Exception {
        QuorumCoordinatorRuntime runtime = runtime(Collections.emptyList());

        Assertions.assertTrue(runtime.isMember(new Address("127.0.0.1", 15811)));
        Assertions.assertFalse(runtime.isMember(new Address("127.0.0.1", 15813)));
        Assertions.assertEquals(
                new ArrayList<>(java.util.Arrays.asList(15811, 15812)),
                runtime.members().stream()
                        .map(Address::getPort)
                        .sorted()
                        .collect(java.util.stream.Collectors.toList()));
    }

    @Test
    void theCoordinatorHostsNoTasks() throws Exception {
        QuorumCoordinatorRuntime runtime = runtime(Collections.emptyList());

        Assertions.assertNull(runtime.getService("SeaTunnelServer"));
        Assertions.assertNotNull(runtime.taskPayloadSerializer());
        Assertions.assertNotNull(runtime.stateStores());
    }

    @Test
    void callWorkerUsesTheTransport() throws Exception {
        AtomicReference<RpcOperation> sent = new AtomicReference<>();
        WorkerRpcTransport transport =
                (worker, operation) -> {
                    sent.set(operation);
                    return java.util.concurrent.CompletableFuture.completedFuture(true);
                };
        QuorumCoordinatorRuntime runtime =
                new QuorumCoordinatorRuntime(
                        membership(Collections.emptyList()),
                        new Address("127.0.0.1", 15800),
                        () -> 1L,
                        transport,
                        Mockito.mock(EngineStateStores.class));

        CheckTaskGroupIsExecutingOperation operation =
                new CheckTaskGroupIsExecutingOperation(new TaskGroupLocation(1L, 2, 3L));

        Assertions.assertEquals(
                Boolean.TRUE,
                runtime.callWorker(new Address("127.0.0.1", 15811), operation).join());
        Assertions.assertSame(operation, sent.get());
    }

    @Test
    void callWorkerRejectsAWorkerThatIsNotALeasedMember() throws Exception {
        QuorumCoordinatorRuntime runtime = runtime(Collections.emptyList());
        CheckTaskGroupIsExecutingOperation operation =
                new CheckTaskGroupIsExecutingOperation(new TaskGroupLocation(1L, 2, 3L));

        ClusterUnavailableException failure =
                Assertions.assertThrows(
                        ClusterUnavailableException.class,
                        () -> runtime.callWorker(new Address("127.0.0.1", 15813), operation));

        Assertions.assertTrue(failure.getMessage().contains("not in the current membership"));
    }

    private static QuorumCoordinatorRuntime runtime(List<WorkerMembershipListener> listeners)
            throws Exception {
        return new QuorumCoordinatorRuntime(
                membership(listeners),
                new Address("127.0.0.1", 15800),
                () -> 1L,
                (worker, operation) -> java.util.concurrent.CompletableFuture.completedFuture(null),
                Mockito.mock(EngineStateStores.class));
    }

    private static WorkerMembership membership(List<WorkerMembershipListener> listeners) {
        List<WorkerMember> members = java.util.Arrays.asList(WORKER_ONE, WORKER_TWO);
        return new WorkerMembership() {
            @Override
            public Collection<WorkerMember> members() {
                return members;
            }

            @Override
            public Optional<WorkerMember> member(String workerId) {
                return members.stream()
                        .filter(member -> member.getWorkerId().equals(workerId))
                        .findFirst();
            }

            @Override
            public void addListener(WorkerMembershipListener listener) {
                listeners.add(listener);
            }

            @Override
            public boolean removeListener(WorkerMembershipListener listener) {
                return listeners.remove(listener);
            }
        };
    }
}
