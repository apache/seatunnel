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

package org.apache.seatunnel.engine.server.protocol.task;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;
import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.common.exception.MissingJobException;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.protocol.MemberClientProtocol.Command;
import org.apache.seatunnel.engine.server.MemberBindings;
import org.apache.seatunnel.engine.server.ReleasedOperationFailures;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.rpc.MemberClientGateway;
import org.apache.seatunnel.engine.server.rpc.MemberRpcServices;

import org.junit.jupiter.api.Test;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.SerializationService;

import java.io.IOException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class ForwardedClientRequestsTest {
    @Test
    void pendingWaitUsesReleasedWireWhenAnOldCoordinatorTakesOver() throws Exception {
        MemberEndpoint first = new MemberEndpoint("master", 5801);
        MemberEndpoint elected = new MemberEndpoint("other", 5802);
        SeaTunnelServer server = mock(SeaTunnelServer.class);
        ZetaClusterBackend cluster = mock(ZetaClusterBackend.class);
        MemberRpcServices services = mock(MemberRpcServices.class);
        MemberClientGateway client = mock(MemberClientGateway.class);
        MemberBindings bindings = mock(MemberBindings.class);
        when(server.getClusterBackend()).thenReturn(cluster);
        when(server.getRpcServices()).thenReturn(services);
        when(server.getMemberBindings()).thenReturn(bindings);
        when(services.clients()).thenReturn(client);
        when(cluster.coordinatorEndpoint()).thenReturn(elected);
        when(bindings.supportsMemberFrames(elected)).thenReturn(false);
        when(client.request(eq(first), eq(Command.WAIT), any(), eq(JobResult.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        Data originalReply = mock(Data.class);
        ForwardedClientRequests requests =
                new ForwardedClientRequests(
                        server,
                        first,
                        mock(SerializationService.class),
                        () -> true,
                        target -> {
                            assertEquals(elected, target);
                            return CompletableFuture.completedFuture(originalReply);
                        });
        assertSame(originalReply, requests.waitForJobComplete(92L).get(10, TimeUnit.SECONDS));
        verify(client).request(eq(first), eq(Command.WAIT), any(), eq(JobResult.class));
        verifyNoMoreInteractions(client);
    }

    @Test
    void restoresBlockingOperationFailureWithoutWrappingTransportErrors() {
        MissingJobException missing = new MissingJobException("Job 42 not found");
        for (Command command : new Command[] {Command.JOB_INFO, Command.JOB_METRICS}) {
            Throwable reply =
                    assertThrows(
                                    CompletionException.class,
                                    () ->
                                            ReleasedOperationFailures.toWire(
                                                            CompletableFuture.failedFuture(missing),
                                                            command)
                                                    .join())
                            .getCause();
            assertEquals(
                    command == Command.JOB_INFO
                            ? SeaTunnelEngineException.class
                            : RuntimeException.class,
                    reply.getClass());
            assertEquals(ExecutionException.class, reply.getCause().getClass());
            assertEquals(JobNotFoundException.class, reply.getCause().getCause().getClass());
            assertEquals(missing.getMessage(), reply.getCause().getCause().getMessage());
        }
        IOException lost = new IOException("lost connection");
        assertSame(
                lost,
                assertThrows(
                                CompletionException.class,
                                () ->
                                        ReleasedOperationFailures.toWire(
                                                        CompletableFuture.failedFuture(lost),
                                                        Command.JOB_INFO)
                                                .join())
                        .getCause());
    }
}
