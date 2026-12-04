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
import org.apache.seatunnel.engine.cluster.rpc.InMemoryRpcDispatcher;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class CoordinatorRpcServiceTest {

    private InMemoryRpcDispatcher dispatcher;
    private SeaTunnelServer server;
    private CoordinatorService coordinatorService;

    @BeforeEach
    void setUp() {
        dispatcher = new InMemoryRpcDispatcher();
        server = Mockito.mock(SeaTunnelServer.class);
        coordinatorService = Mockito.mock(CoordinatorService.class);
        Mockito.when(server.getCoordinatorService()).thenReturn(coordinatorService);
    }

    @Test
    void registersBothControlMethods() {
        CoordinatorRpcService.register(dispatcher, server);

        Assertions.assertTrue(dispatcher.handler(CoordinatorRpc.JOB_STATUS).isPresent());
        Assertions.assertTrue(dispatcher.handler(CoordinatorRpc.NODE_HTTP_PORT).isPresent());
    }

    @Test
    void jobStatusHandlerAnswersFromTheCoordinator() {
        CoordinatorRpcService.register(dispatcher, server);
        Mockito.when(coordinatorService.getJobStatus(42L)).thenReturn(JobStatus.RUNNING);

        byte[] response =
                dispatcher.invoke(
                        CoordinatorRpc.JOB_STATUS, CoordinatorRpc.encodeJobStatusRequest(42L));

        Assertions.assertEquals(
                JobStatus.RUNNING.ordinal(), CoordinatorRpc.decodeJobStatusResponse(response));
        Mockito.verify(coordinatorService).getJobStatus(42L);
    }

    @Test
    void jobStatusHandlerResolvesTheCoordinatorOnEveryCall() {
        CoordinatorRpcService.register(dispatcher, server);
        CoordinatorService replacement = Mockito.mock(CoordinatorService.class);
        Mockito.when(coordinatorService.getJobStatus(1L)).thenReturn(JobStatus.CREATED);
        Mockito.when(replacement.getJobStatus(1L)).thenReturn(JobStatus.DOING_SAVEPOINT);
        Mockito.when(server.getCoordinatorService()).thenReturn(replacement);

        byte[] response =
                dispatcher.invoke(
                        CoordinatorRpc.JOB_STATUS, CoordinatorRpc.encodeJobStatusRequest(1L));

        Assertions.assertEquals(
                JobStatus.DOING_SAVEPOINT.ordinal(),
                CoordinatorRpc.decodeJobStatusResponse(response));
    }

    @Test
    void httpPortHandlerAnswersFromTheServer() {
        CoordinatorRpcService.register(dispatcher, server);
        Mockito.when(server.getHttpPort()).thenReturn(18085);

        byte[] response =
                dispatcher.invoke(
                        CoordinatorRpc.NODE_HTTP_PORT, CoordinatorRpc.encodeNodeHttpPortRequest());

        Assertions.assertEquals(18085, CoordinatorRpc.decodeNodeHttpPortResponse(response));
    }

    @Test
    void malformedRequestFailsWithoutReachingTheCoordinator() {
        CoordinatorRpcService.register(dispatcher, server);

        Assertions.assertThrows(
                ClusterException.class,
                () -> dispatcher.invoke(CoordinatorRpc.JOB_STATUS, new byte[] {0x00}));
        Mockito.verifyNoInteractions(coordinatorService);
    }

    @Test
    void unregisterRemovesBothMethods() {
        CoordinatorRpcService.register(dispatcher, server);

        CoordinatorRpcService.unregister(dispatcher);

        Assertions.assertTrue(dispatcher.methods().isEmpty());
    }
}
