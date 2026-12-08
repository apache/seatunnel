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

import org.apache.seatunnel.engine.hazelcast.compat.TaskCommandMemberOperation;
import org.apache.seatunnel.engine.protocol.TaskCommandProtocol;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskStartOperation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.impl.MemberImpl;
import com.hazelcast.internal.cluster.ClusterService;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.ExceptionAction;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.OperationService;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.util.UUID;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class HazelcastTaskCommandsTest {
    private final NodeEngine engine = mock(NodeEngine.class);
    private final ClusterService cluster = mock(ClusterService.class);
    private final OperationService operations = mock(OperationService.class);
    private final InvocationBuilder builder = mock(InvocationBuilder.class);
    private final InvocationFuture<?> reply = mock(InvocationFuture.class);
    private final Address worker = Address.createUnresolvedAddress("worker", 5802);
    private final TaskLocation task = new TaskLocation(new TaskGroupLocation(77, 2, 9), 6, 1);

    @BeforeEach
    void setUp() {
        when(engine.getClusterService()).thenReturn(cluster);
        when(engine.getOperationService()).thenReturn(operations);
        when(operations.createInvocationBuilder(anyString(), any(Operation.class), eq(worker)))
                .thenReturn(builder);
        when(builder.setTryCount(1)).thenReturn(builder);
        when(builder.setAsync()).thenReturn(builder);
        doReturn(reply).when(builder).invoke();
    }

    @Test
    void lostResponseDoesNotReplayTheMutationOnAnotherIncarnationOrProtocol() throws Exception {
        MemberImpl member = mock(MemberImpl.class);
        when(member.getAttribute(anyString())).thenReturn("1");
        when(member.getUuid()).thenReturn(UUID.randomUUID());
        when(cluster.getMember(worker)).thenReturn(member, mock(MemberImpl.class));
        ExecutionException failure =
                new ExecutionException(new IllegalStateException("lost response"));
        when(reply.get()).thenThrow(failure);
        InvocationFuture<?> future =
                HazelcastTaskCommands.send(
                        engine,
                        worker,
                        false,
                        TaskCommandProtocol.Command.START_TASK,
                        task,
                        0,
                        () -> {
                            throw new AssertionError("legacy retry");
                        });
        assertSame(failure, assertThrows(ExecutionException.class, future::get));
        verify(operations)
                .createInvocationBuilder(
                        anyString(), any(TaskCommandMemberOperation.class), eq(worker));
        verify(builder).setTryCount(1);
        verify(cluster).getMember(worker);
        assertEquals(
                ExceptionAction.THROW_EXCEPTION,
                new TaskCommandMemberOperation().onInvocationException(failure));
    }

    @Test
    void unadvertisedMemberGetsExactlyOneOriginalOperation() {
        when(cluster.getMember(worker)).thenReturn(mock(MemberImpl.class));
        assertSame(
                reply,
                HazelcastTaskCommands.send(
                        engine,
                        worker,
                        false,
                        TaskCommandProtocol.Command.START_TASK,
                        task,
                        0,
                        () -> new NotifyTaskStartOperation(task)));
        verify(operations)
                .createInvocationBuilder(
                        anyString(), any(NotifyTaskStartOperation.class), eq(worker));
        verify(builder, never()).setTryCount(anyInt());
    }

    @Test
    void legacyJavaFacadeBypassesMemberNegotiation() {
        assertSame(
                reply,
                HazelcastTaskCommands.send(
                        engine,
                        worker,
                        true,
                        TaskCommandProtocol.Command.START_TASK,
                        task,
                        0,
                        () -> new NotifyTaskStartOperation(task)));
        verifyNoInteractions(cluster);
        verify(operations)
                .createInvocationBuilder(
                        anyString(), any(NotifyTaskStartOperation.class), eq(worker));
    }
}
