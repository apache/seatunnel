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

package org.apache.seatunnel.engine.server.resourcemanager.opeartion;

import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.nio.BufferObjectDataOutput;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.internal.server.ServerConnection;
import com.hazelcast.internal.server.ServerConnectionManager;
import com.hazelcast.spi.impl.NodeEngine;

import java.io.IOException;
import java.util.Collections;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies the two payload formats of the fixed-slot Worker heartbeat.
 *
 * <p>Coverage: the compact fixed-slot payload keeps the exact allocation identity, worker load and
 * every reconstructed profile field byte-identical; the legacy payload of a dynamic-slot worker is
 * unchanged; a truncated frame cannot allocate an oversized slot array; and a master advertises the
 * compact codec version as the heartbeat response while a dynamic worker keeps the legacy payload.
 */
class WorkerHeartbeatOperationTest {

    private final InternalSerializationService serialization =
            new DefaultSerializationServiceBuilder().build();

    @AfterEach
    void disposeSerializationService() {
        serialization.dispose();
    }

    @Test
    void compressesFixedSlotsAndPreservesAllocationIdentityAndWorkerLoad() throws Exception {
        Address worker = new Address("127.0.0.1", 5802);
        ResourceProfile resource = new ResourceProfile(CPU.of(2), Memory.of(20L));
        SlotProfile[] assigned = new SlotProfile[512];
        SlotProfile[] free = new SlotProfile[512];
        for (int index = 0; index < assigned.length; index++) {
            assigned[index] = new SlotProfile(worker, index, resource, "worker-sequence");
            assigned[index].assign(5000L + index, new UUID(1L, index).toString());
            free[index] =
                    new SlotProfile(worker, index + assigned.length, resource, "free-sequence");
            free[index].assign(10000L + index);
            free[index].unassigned();
        }
        WorkerProfile profile =
                new WorkerProfile(
                        worker,
                        resource,
                        new ResourceProfile(CPU.of(1), Memory.of(10L)),
                        false,
                        assigned,
                        free,
                        Collections.singletonMap("group", "large"));
        profile.setSystemLoadInfo(new SystemLoadInfo(0.25, 0.75));
        WorkerHeartbeatOperation heartbeat = new WorkerHeartbeatOperation(profile, true);
        Data data = serialization.toData(heartbeat);
        WorkerHeartbeatOperation restored = serialization.toObject(data);

        assertEquals(ResourceDataSerializerHook.FIXED_SLOT_HEARTBEAT_TYPE, restored.getClassId());
        assertTrue(data.dataSize() * 5L < serialization.toData(profile).dataSize());

        BufferObjectDataOutput payload = serialization.createObjectDataOutput();
        restored.writeInternal(payload);
        WorkerProfile decoded =
                WorkerHeartbeatOperation.readFixedWorkerProfile(
                        serialization.createObjectDataInput(payload.toByteArray()));
        assertArrayEquals(
                serialization.toData(profile).toByteArray(),
                serialization.toData(decoded).toByteArray());
    }

    @Test
    void rechecksTheAdvertisedMemberAtInvocationAndOnRetry() throws Exception {
        Address address = new Address("127.0.0.1", 5801);
        UUID advertised = UUID.randomUUID();
        NodeEngine engine = Mockito.mock(NodeEngine.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(engine.getClusterService().getMember(address).getUuid())
                .thenReturn(advertised, UUID.randomUUID());
        WorkerHeartbeatOperation heartbeat = new WorkerHeartbeatOperation(null, advertised);
        heartbeat.setNodeEngine(engine);
        heartbeat.setTarget(address);
        assertEquals(ResourceDataSerializerHook.FIXED_SLOT_HEARTBEAT_TYPE, heartbeat.getClassId());
        heartbeat.setTarget(address);
        assertEquals(ResourceDataSerializerHook.WORKER_HEARTBEAT_TYPE, heartbeat.getClassId());
    }

    @Test
    void serializesLegacyTypeWhenTheSelectedSocketChangesOrFallsBackToAddress() throws Exception {
        Address master = new Address("127.0.0.1", 5801);
        UUID advertised = UUID.randomUUID();
        NodeEngine engine = Mockito.mock(NodeEngine.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(engine.getClusterService().getMember(master).getUuid()).thenReturn(advertised);
        ServerConnectionManager connections = Mockito.mock(ServerConnectionManager.class);
        ServerConnection original = Mockito.mock(ServerConnection.class);
        ServerConnection replacement = Mockito.mock(ServerConnection.class);
        Mockito.when(original.getRemoteUuid()).thenReturn(advertised);
        Mockito.when(replacement.getRemoteUuid()).thenReturn(UUID.randomUUID());
        Mockito.when(connections.getOrConnect(master, 0))
                .thenReturn(original)
                .thenReturn(replacement)
                .thenReturn(null);
        ResourceProfile resource = new ResourceProfile();
        WorkerProfile profile =
                new WorkerProfile(
                        new Address("127.0.0.1", 5802),
                        resource,
                        resource,
                        false,
                        new SlotProfile[0],
                        new SlotProfile[0],
                        Collections.emptyMap());

        for (ServerConnection expected : new ServerConnection[] {original, replacement, null}) {
            WorkerHeartbeatOperation heartbeat = new WorkerHeartbeatOperation(profile, advertised);
            heartbeat.setNodeEngine(engine);
            heartbeat.setTarget(master);
            assertEquals(
                    ResourceDataSerializerHook.FIXED_SLOT_HEARTBEAT_TYPE, heartbeat.getClassId());
            assertSame(
                    expected,
                    heartbeat.bindHeartbeatConnection(connections).getOrConnect(master, 0));
            WorkerHeartbeatOperation received =
                    serialization.toObject(serialization.toData(heartbeat));
            assertEquals(
                    expected == original
                            ? ResourceDataSerializerHook.FIXED_SLOT_HEARTBEAT_TYPE
                            : ResourceDataSerializerHook.WORKER_HEARTBEAT_TYPE,
                    received.getClassId());
        }
    }

    @Test
    void keepsTheLegacyHeartbeatForDynamicSlots() throws Exception {
        Address worker = new Address("127.0.0.1", 5802);
        ResourceProfile resource = new ResourceProfile();
        SlotProfile slot = new SlotProfile(worker, 1, resource, "dynamic-sequence");
        slot.assign(100L);
        WorkerProfile profile =
                new WorkerProfile(
                        worker,
                        resource,
                        resource,
                        true,
                        new SlotProfile[] {slot},
                        new SlotProfile[0],
                        Collections.emptyMap());
        WorkerHeartbeatOperation heartbeat = new WorkerHeartbeatOperation(profile, false);
        BufferObjectDataOutput legacy = serialization.createObjectDataOutput();
        legacy.writeObject(profile);
        BufferObjectDataOutput actual = serialization.createObjectDataOutput();
        heartbeat.writeInternal(actual);
        assertEquals(ResourceDataSerializerHook.WORKER_HEARTBEAT_TYPE, heartbeat.getClassId());
        assertArrayEquals(legacy.toByteArray(), actual.toByteArray());
    }

    @Test
    void keepsTheLegacyPayloadOfAFixedSlotWorkerWhenTheMasterDidNotAdvertiseTheCodec()
            throws Exception {
        // A Worker that has not received an advertisement, for example because the active master is
        // an older release, must send exactly the pre-existing operation: type 1 with the whole
        // worker profile. Anything else would be rejected by an older master.
        Address worker = new Address("127.0.0.1", 5802);
        ResourceProfile resource = new ResourceProfile(CPU.of(2), Memory.of(20L));
        SlotProfile assigned = new SlotProfile(worker, 0, resource, "worker-sequence");
        assigned.assign(5000L, UUID.randomUUID().toString());
        WorkerProfile profile =
                new WorkerProfile(
                        worker,
                        resource,
                        resource,
                        false,
                        new SlotProfile[] {assigned},
                        new SlotProfile[0],
                        Collections.emptyMap());

        WorkerHeartbeatOperation heartbeat = new WorkerHeartbeatOperation(profile, false);
        BufferObjectDataOutput legacy = serialization.createObjectDataOutput();
        legacy.writeObject(profile);
        BufferObjectDataOutput actual = serialization.createObjectDataOutput();
        heartbeat.writeInternal(actual);

        assertEquals(ResourceDataSerializerHook.WORKER_HEARTBEAT_TYPE, heartbeat.getClassId());
        assertArrayEquals(legacy.toByteArray(), actual.toByteArray());
    }

    @Test
    void advertisesTheCompactCodecVersionToTheSendingWorker() {
        // The advertisement is what lets a Worker switch formats only for a master that can decode
        // the compact operation; an older master keeps answering null.
        assertEquals(
                WorkerHeartbeatOperation.COMPACT_HEARTBEAT_VERSION,
                new WorkerHeartbeatOperation(true).getResponse());
    }

    @Test
    void rejectsAnOversizedCountInATruncatedFrame() throws Exception {
        BufferObjectDataOutput output = serialization.createObjectDataOutput();
        output.writeObject(new Address("127.0.0.1", 5802));
        output.writeObject(new ResourceProfile());
        output.writeObject(new ResourceProfile());
        output.writeObject(Collections.emptyMap());
        output.writeObject(null);
        output.writeString("worker-sequence");
        output.writeInt(Integer.MAX_VALUE);
        assertThrows(
                IOException.class,
                () ->
                        WorkerHeartbeatOperation.readFixedWorkerProfile(
                                serialization.createObjectDataInput(output.toByteArray())));
    }
}
