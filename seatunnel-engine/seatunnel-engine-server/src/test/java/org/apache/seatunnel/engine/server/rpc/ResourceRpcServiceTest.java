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

import org.apache.seatunnel.engine.cluster.rpc.InMemoryRpcDispatcher;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.diagnostic.WorkerResourceDiagnostic;
import org.apache.seatunnel.engine.server.diagnostic.WorkerResourceSnapshot;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;

class ResourceRpcServiceTest {

    private InMemoryRpcDispatcher dispatcher;
    private SeaTunnelServer server;
    private CoordinatorService coordinatorService;
    private SlotService slotService;

    @BeforeEach
    void setUp() {
        dispatcher = new InMemoryRpcDispatcher();
        server = Mockito.mock(SeaTunnelServer.class);
        coordinatorService = Mockito.mock(CoordinatorService.class);
        slotService = Mockito.mock(SlotService.class);
        Mockito.when(server.getCoordinatorService()).thenReturn(coordinatorService);
        Mockito.when(server.getSlotService()).thenReturn(slotService);
    }

    @Test
    void registersEveryResourceMethod() {
        ResourceRpcService.register(dispatcher, server);

        Assertions.assertTrue(dispatcher.handler(ResourceRpc.WORKER_HEARTBEAT).isPresent());
        Assertions.assertTrue(dispatcher.handler(ResourceRpc.SYNC_WORKER_PROFILE).isPresent());
        Assertions.assertTrue(dispatcher.handler(ResourceRpc.RESET_RESOURCE).isPresent());
        Assertions.assertTrue(dispatcher.handler(ResourceRpc.REQUEST_SLOT).isPresent());
        Assertions.assertTrue(dispatcher.handler(ResourceRpc.RELEASE_SLOT).isPresent());
        Assertions.assertTrue(dispatcher.handler(ResourceRpc.WORKER_RESOURCES).isPresent());
    }

    @Test
    void workerProfileRoundTripsEveryField() {
        WorkerProfile profile = sampleProfile();
        WorkerProfile decoded =
                ResourceRpc.decodeWorkerHeartbeatRequest(
                        ResourceRpc.encodeWorkerHeartbeatRequest(profile));

        Assertions.assertEquals("127.0.0.1", decoded.getAddress().getHost());
        Assertions.assertEquals(5801, decoded.getAddress().getPort());
        Assertions.assertEquals(4, decoded.getProfile().getCpu().getCore());
        Assertions.assertEquals(1024, decoded.getProfile().getHeapMemory().getBytes());
        Assertions.assertTrue(decoded.isDynamicSlot());
        Assertions.assertEquals(1, decoded.getAssignedSlots().length);
        Assertions.assertTrue(decoded.getAssignedSlots()[0].isAssigned());
        Assertions.assertEquals(9L, decoded.getAssignedSlots()[0].getOwnerJobID());
        Assertions.assertEquals(0, decoded.getUnassignedSlots().length);
        Assertions.assertEquals("v", decoded.getAttributes().get("k"));
        Assertions.assertEquals(0.5, decoded.getSystemLoadInfo().getMemPercentage(), 0.0001);
        Assertions.assertEquals(0.25, decoded.getSystemLoadInfo().getCpuPercentage(), 0.0001);
    }

    @Test
    void workerResourceSnapshotRoundTripsEveryField() {
        WorkerResourceDiagnostic worker =
                new WorkerResourceDiagnostic(
                        "127.0.0.1:5801",
                        new HashMap<>(Collections.singletonMap("k", "v")),
                        4,
                        3,
                        1,
                        true,
                        8,
                        6,
                        2048L,
                        1024L,
                        0.5,
                        0.25,
                        Arrays.asList(11L, 12L));
        WorkerResourceSnapshot snapshot =
                new WorkerResourceSnapshot(true, 1700000000000L, Arrays.asList(worker));

        WorkerResourceSnapshot decoded =
                ResourceRpc.decodeWorkerResourceSnapshotResponse(
                        ResourceRpc.encodeWorkerResourceSnapshotResponse(snapshot));

        Assertions.assertTrue(decoded.isAvailable());
        Assertions.assertEquals(1700000000000L, decoded.getCollectedAt());
        WorkerResourceDiagnostic decodedWorker = decoded.getWorkers().get(0);
        Assertions.assertEquals("127.0.0.1:5801", decodedWorker.getAddress());
        Assertions.assertEquals(4, decodedWorker.getTotalSlots());
        Assertions.assertEquals(3, decodedWorker.getFreeSlots());
        Assertions.assertEquals(Integer.valueOf(8), decodedWorker.getTotalCpuCores());
        Assertions.assertEquals(Long.valueOf(1024L), decodedWorker.getAvailableHeapMemoryBytes());
        Assertions.assertEquals(Arrays.asList(11L, 12L), decodedWorker.getRunningJobIds());
    }

    @Test
    void workerResourcesHandlerAnswersFromTheResourceManager() {
        ResourceManager resourceManager = Mockito.mock(ResourceManager.class);
        Mockito.when(resourceManager.getRegisterWorker())
                .thenReturn(new java.util.concurrent.ConcurrentHashMap<>());
        Mockito.when(coordinatorService.getResourceManager()).thenReturn(resourceManager);
        ResourceRpcService.register(dispatcher, server);

        WorkerResourceSnapshot decoded =
                ResourceRpc.decodeWorkerResourceSnapshotResponse(
                        dispatcher.invoke(
                                ResourceRpc.WORKER_RESOURCES, ResourceRpc.encodeEmptyRequest()));

        Assertions.assertTrue(decoded.isAvailable());
        Assertions.assertTrue(decoded.getWorkers().isEmpty());
    }

    @Test
    void heartbeatHandlerDelegatesToTheResourceManager() {
        ResourceManager resourceManager = Mockito.mock(ResourceManager.class);
        Mockito.when(coordinatorService.getResourceManager()).thenReturn(resourceManager);
        ResourceRpcService.register(dispatcher, server);
        WorkerProfile profile = sampleProfile();

        byte[] response =
                dispatcher.invoke(
                        ResourceRpc.WORKER_HEARTBEAT,
                        ResourceRpc.encodeWorkerHeartbeatRequest(profile));
        ResourceRpc.decodeEmptyResponse(response);

        ArgumentCaptor<WorkerProfile> captured = ArgumentCaptor.forClass(WorkerProfile.class);
        Mockito.verify(resourceManager).heartbeat(captured.capture());
        Assertions.assertEquals(5801, captured.getValue().getAddress().getPort());
    }

    @Test
    void syncAndResetHandlersDelegateToTheSlotService() {
        WorkerProfile profile = sampleProfile();
        Mockito.when(slotService.getWorkerProfile()).thenReturn(profile);
        ResourceRpcService.register(dispatcher, server);

        byte[] response =
                dispatcher.invoke(
                        ResourceRpc.SYNC_WORKER_PROFILE, ResourceRpc.encodeEmptyRequest());
        WorkerProfile decoded = ResourceRpc.decodeWorkerProfileResponse(response);
        ResourceRpc.decodeEmptyResponse(
                dispatcher.invoke(ResourceRpc.RESET_RESOURCE, ResourceRpc.encodeEmptyRequest()));

        Assertions.assertEquals(5801, decoded.getAddress().getPort());
        Mockito.verify(slotService).reset();
    }

    @Test
    void syncHandlerReportsNoProfileWhenTheNodeRunsNoSlotService() {
        Mockito.when(server.getSlotService()).thenReturn(null);
        ResourceRpcService.register(dispatcher, server);

        WorkerProfile decoded =
                ResourceRpc.decodeWorkerProfileResponse(
                        dispatcher.invoke(
                                ResourceRpc.SYNC_WORKER_PROFILE, ResourceRpc.encodeEmptyRequest()));

        Assertions.assertNull(decoded);
    }

    @Test
    void requestSlotHandlerReturnsTheAllocation() {
        WorkerProfile profile = sampleProfile();
        SlotProfile slot = profile.getAssignedSlots()[0];
        Mockito.when(slotService.requestSlot(Mockito.eq(9L), Mockito.any(ResourceProfile.class)))
                .thenReturn(new SlotAndWorkerProfile(profile, slot));
        ResourceRpcService.register(dispatcher, server);

        SlotAndWorkerProfile decoded =
                ResourceRpc.decodeSlotAndWorkerProfileResponse(
                        dispatcher.invoke(
                                ResourceRpc.REQUEST_SLOT,
                                ResourceRpc.encodeRequestSlotRequest(9L, profile.getProfile())));

        Assertions.assertEquals(1, decoded.getSlotProfile().getSlotID());
        Assertions.assertEquals("seq", decoded.getSlotProfile().getSequence());
        Assertions.assertEquals(5801, decoded.getWorkerProfile().getAddress().getPort());
    }

    @Test
    void releaseSlotHandlerReturnsTheWorkerProfileEvenWhenTheSlotBelongsElsewhere() {
        WorkerProfile profile = sampleProfile();
        SlotProfile slot = profile.getAssignedSlots()[0];
        Mockito.when(slotService.getWorkerProfile()).thenReturn(profile);
        Mockito.doThrow(new WrongTargetSlotException()).when(slotService).releaseSlot(9L, slot);
        ResourceRpcService.register(dispatcher, server);

        WorkerProfile decoded =
                ResourceRpc.decodeWorkerProfileResponse(
                        dispatcher.invoke(
                                ResourceRpc.RELEASE_SLOT,
                                ResourceRpc.encodeReleaseSlotRequest(9L, slot)));

        Assertions.assertEquals(5801, decoded.getAddress().getPort());
        Mockito.verify(slotService).releaseSlot(Mockito.eq(9L), Mockito.any(SlotProfile.class));
    }

    private WorkerProfile sampleProfile() {
        ResourceProfile resources = new ResourceProfile(CPU.of(4), Memory.of(1024));
        SlotProfile assigned =
                new SlotProfile(
                        Address.createUnresolvedAddress("127.0.0.1", 5801), 1, resources, "seq");
        assigned.assign(9L);
        WorkerProfile profile =
                new WorkerProfile(
                        Address.createUnresolvedAddress("127.0.0.1", 5801),
                        resources,
                        resources,
                        true,
                        new SlotProfile[] {assigned},
                        new SlotProfile[0],
                        Collections.singletonMap("k", "v"));
        profile.setSystemLoadInfo(new SystemLoadInfo(0.5, 0.25));
        return profile;
    }
}
