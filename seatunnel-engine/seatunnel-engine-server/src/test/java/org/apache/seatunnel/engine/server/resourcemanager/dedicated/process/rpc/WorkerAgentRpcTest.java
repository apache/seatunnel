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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.rpc;

import org.apache.seatunnel.engine.cluster.rpc.InMemoryRpcDispatcher;
import org.apache.seatunnel.engine.rpc.GrpcRpcClient;
import org.apache.seatunnel.engine.rpc.GrpcRpcServer;
import org.apache.seatunnel.engine.rpc.NodeRole;
import org.apache.seatunnel.engine.rpc.StaticCoordinatorDirectory;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.WorkerAgent;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.WorkerLaunchRequest;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.WorkerProcessInfo;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerAgentRpcTest {

    private RecordingAgent agent;
    private GrpcRpcServer server;
    private GrpcRpcClient client;
    private GrpcWorkerAgent remote;

    @BeforeEach
    void start() {
        agent = new RecordingAgent();
        InMemoryRpcDispatcher registry = new InMemoryRpcDispatcher();
        WorkerAgentRpcService.register(registry, agent);
        server =
                GrpcRpcServer.builder()
                        .setClusterId("cluster-a")
                        .setHost("127.0.0.1")
                        .setPort(0)
                        .setRole(NodeRole.WORKER)
                        .setRegistry(registry)
                        .setCoordinatorDirectory(
                                new StaticCoordinatorDirectory(false, "127.0.0.1:1"))
                        .build();
        client =
                GrpcRpcClient.builder()
                        .setClusterId("cluster-a")
                        .setCoordinatorDirectory(
                                new StaticCoordinatorDirectory(false, "127.0.0.1:1"))
                        .build();
        remote = new GrpcWorkerAgent("host-1", "127.0.0.1:" + server.getPort(), client, () -> 7L);
    }

    @AfterEach
    void stop() {
        if (client != null) {
            client.close();
        }
        if (server != null) {
            server.close();
        }
    }

    @Test
    void roundTripsTheAgentSurface() {
        remote.launch(new WorkerLaunchRequest(7, "7-1", 2048, 1, 2));
        assertEquals(1, agent.launches.size());
        assertEquals(7, agent.launches.get(0).getJobId());
        assertEquals("7-1", agent.launches.get(0).getResourceId());
        assertEquals(2048, agent.launches.get(0).getMemoryMb());
        assertEquals(1, agent.launches.get(0).getCpuCores());
        assertEquals(2, agent.launches.get(0).getSlots());

        agent.reported =
                Collections.singletonList(
                        new WorkerProcessInfo("7-1", 7, 4242L, WorkerProcessInfo.State.RUNNING));

        List<WorkerProcessInfo> processes = remote.processes();
        assertEquals(1, processes.size());
        assertEquals("7-1", processes.get(0).getResourceId());
        assertEquals(7, processes.get(0).getOwnerJobId());
        assertEquals(4242L, processes.get(0).getPid());
        assertEquals(WorkerProcessInfo.State.RUNNING, processes.get(0).getState());

        remote.terminate("7-1");
        assertEquals(Collections.singletonList("7-1"), agent.terminated);
    }

    @Test
    void reportsAgentFailuresAsEngineErrors() {
        agent.failure =
                new IllegalStateException(
                        "Host 'host-1' reached its limit of concurrent worker launches");

        Exception failure =
                assertThrows(
                        Exception.class,
                        () -> remote.launch(new WorkerLaunchRequest(7, "7-1", 2048, 1, 2)));
        assertTrue(rootMessage(failure).contains("concurrent worker launches"));
        assertTrue(agent.launches.isEmpty());
    }

    @Test
    void rejectsMalformedFrames() {
        Exception failure =
                assertThrows(
                        Exception.class,
                        () ->
                                client.call(
                                        server.getAddress(),
                                        WorkerAgentRpc.LAUNCH,
                                        1L,
                                        new byte[] {1, 2, 3}));

        assertTrue(rootMessage(failure).contains("worker agent frame"));
    }

    private static String rootMessage(Throwable failure) {
        Throwable current = failure;
        while (current.getCause() != null) {
            current = current.getCause();
        }
        return current.getMessage();
    }

    private static final class RecordingAgent implements WorkerAgent {

        private final List<WorkerLaunchRequest> launches = new ArrayList<>();
        private final List<String> terminated = new ArrayList<>();
        private List<WorkerProcessInfo> reported = Collections.emptyList();
        private RuntimeException failure;

        @Override
        public void launch(WorkerLaunchRequest request) {
            if (failure != null) {
                throw failure;
            }
            launches.add(request);
        }

        @Override
        public void terminate(String resourceId) {
            terminated.add(resourceId);
        }

        @Override
        public List<WorkerProcessInfo> processes() {
            return reported;
        }
    }
}
