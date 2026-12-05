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

package org.apache.seatunnel.engine.server.rpc.hazelcast;

import org.apache.seatunnel.engine.hazelcast.compat.TaskGroupMemberOperation;
import org.apache.seatunnel.engine.protocol.TaskGroupProtocol;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupIsExecutingOperation;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.impl.MemberImpl;
import com.hazelcast.internal.cluster.ClusterService;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.OperationService;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.util.UUID;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class HazelcastTaskGroupQueriesTest {
    private final NodeEngine engine = mock(NodeEngine.class);
    private final ClusterService cluster = mock(ClusterService.class);
    private final OperationService operations = mock(OperationService.class);
    private final InvocationBuilder builder = mock(InvocationBuilder.class);
    private final InvocationFuture<?> reply = mock(InvocationFuture.class);
    private final MemberImpl current = mock(MemberImpl.class);
    private final Address worker = Address.createUnresolvedAddress("worker", 5802);
    private final TaskGroupLocation group = new TaskGroupLocation(77, 2, 9);

    @BeforeEach
    void setUp() {
        when(engine.getClusterService()).thenReturn(cluster);
        when(engine.getOperationService()).thenReturn(operations);
        when(cluster.getMember(worker)).thenReturn(current);
        when(current.getUuid()).thenReturn(UUID.randomUUID());
        when(operations.createInvocationBuilder(anyString(), any(Operation.class), eq(worker)))
                .thenReturn(builder);
        when(builder.setAsync()).thenReturn(builder);
        doReturn(reply).when(builder).invoke();
    }

    @Test
    void sendsTheOriginalOperationToAReleaseMember() throws Exception {
        doReturn(true).when(reply).get();
        assertTrue(HazelcastTaskGroupQueries.isExecuting(engine, worker, group));
        verify(operations)
                .createInvocationBuilder(
                        anyString(), any(CheckTaskGroupIsExecutingOperation.class), eq(worker));
    }

    @Test
    void sendsTheEngineFrameToANegotiatedMember() throws Exception {
        when(current.getAttribute(anyString())).thenReturn("1");
        doReturn(TaskGroupProtocol.executionReply(true)).when(reply).get();
        assertTrue(HazelcastTaskGroupQueries.isExecuting(engine, worker, group));
        verify(operations)
                .createInvocationBuilder(
                        anyString(), any(TaskGroupMemberOperation.class), eq(worker));
    }

    @Test
    void retriesOnlyWhenTheNegotiatedMemberWasReplacedByAReleaseMember() throws Exception {
        when(current.getAttribute(anyString())).thenReturn("1");
        MemberImpl replacement = mock(MemberImpl.class);
        when(replacement.getUuid()).thenReturn(UUID.randomUUID());
        when(cluster.getMember(worker)).thenReturn(current, replacement);
        doThrow(new ExecutionException(new IllegalStateException("departed")))
                .doReturn(true)
                .when(reply)
                .get();
        assertTrue(HazelcastTaskGroupQueries.isExecuting(engine, worker, group));
        ArgumentCaptor<Operation> calls = ArgumentCaptor.forClass(Operation.class);
        verify(operations, times(2))
                .createInvocationBuilder(anyString(), calls.capture(), eq(worker));
        assertEquals(TaskGroupMemberOperation.class, calls.getAllValues().get(0).getClass());
        assertEquals(
                CheckTaskGroupIsExecutingOperation.class, calls.getAllValues().get(1).getClass());
    }

    @Test
    void preservesRemoteFailureForTheSameIncarnation() throws Exception {
        when(current.getAttribute(anyString())).thenReturn("1");
        ExecutionException failure =
                new ExecutionException(new IllegalStateException("remote failure"));
        when(reply.get()).thenThrow(failure);
        assertEquals(
                failure,
                assertThrows(
                        ExecutionException.class,
                        () -> HazelcastTaskGroupQueries.isExecuting(engine, worker, group)));
        verify(operations)
                .createInvocationBuilder(
                        anyString(), any(TaskGroupMemberOperation.class), eq(worker));
    }
}
