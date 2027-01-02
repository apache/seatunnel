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

package org.apache.seatunnel.engine.server.execution.gateway;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.task.operation.source.LastCheckpointNotifyOperation;

import org.junit.jupiter.api.Test;

import com.hazelcast.spi.impl.InternalCompletableFuture;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MemberTaskOperationGatewayTest {
    @Test
    @SuppressWarnings("unchecked")
    void finalNotificationPreservesThePendingInvocationAndItsFailure() {
        NodeEngine node = mock(NodeEngine.class, RETURNS_DEEP_STUBS);
        LastCheckpointNotifyOperation notification = new LastCheckpointNotifyOperation();
        InvocationBuilder builder =
                node.getOperationService()
                        .createInvocationBuilder(
                                SeaTunnelServer.SERVICE_NAME, notification, node.getMasterAddress())
                        .setAsync();
        InvocationFuture<Object> invocation = mock(InvocationFuture.class);
        InternalCompletableFuture<Object> reply = new InternalCompletableFuture<>();
        when(invocation.toCompletableFuture()).thenReturn(reply);
        when(builder.invoke()).thenReturn(invocation);

        TaskOperationGateway gateway = new MemberTaskOperationGateway(node);
        CompletionStage<Object> result = gateway.sendToMaster(notification);
        assertSame(invocation, result);
        assertFalse(result.toCompletableFuture().isDone());
        IllegalStateException failure = new IllegalStateException("master unavailable");
        reply.completeExceptionally(failure);
        assertSame(
                failure,
                assertThrows(CompletionException.class, () -> result.toCompletableFuture().join())
                        .getCause());
    }
}
