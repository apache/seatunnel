/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.server.serializable;

import org.apache.seatunnel.engine.server.resourcemanager.opeartion.GetWorkerResourcesOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.VersionedSyncWorkerProfileOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.VersionedWorkerHeartbeatOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.VersionedWorkerProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.nio.BufferObjectDataOutput;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;

class ResourceDataSerializerHookTest {

    @Test
    void shouldRegisterGetWorkerResourcesOperation() {
        IdentifiedDataSerializable serializable =
                new ResourceDataSerializerHook()
                        .createFactory()
                        .create(ResourceDataSerializerHook.GET_WORKER_RESOURCES_TYPE);

        assertInstanceOf(GetWorkerResourcesOperation.class, serializable);
    }

    @Test
    void shouldRegisterVersionedProfileOperations() {
        assertEquals(
                VersionedWorkerProfile.class,
                new ResourceDataSerializerHook()
                        .createFactory()
                        .create(ResourceDataSerializerHook.VERSIONED_WORKER_PROFILE_TYPE)
                        .getClass());
        assertEquals(
                VersionedWorkerHeartbeatOperation.class,
                new ResourceDataSerializerHook()
                        .createFactory()
                        .create(ResourceDataSerializerHook.VERSIONED_WORKER_HEARTBEAT_TYPE)
                        .getClass());
        assertEquals(
                VersionedSyncWorkerProfileOperation.class,
                new ResourceDataSerializerHook()
                        .createFactory()
                        .create(ResourceDataSerializerHook.VERSIONED_SYNC_WORKER_PROFILE_TYPE)
                        .getClass());
    }

    @Test
    void workerProfileWireLayoutStaysReadableInBothDirectionsWithLegacyPeers() throws IOException {
        InternalSerializationService serializationService =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        try {
            Address worker = new Address("127.0.0.1", 5801);
            SlotProfile slot = new SlotProfile(worker, 1, new ResourceProfile(), "slot-sequence");
            WorkerProfile profile =
                    new WorkerProfile(
                            worker,
                            new ResourceProfile(),
                            new ResourceProfile(),
                            false,
                            new SlotProfile[] {slot},
                            new SlotProfile[0],
                            Collections.emptyMap());
            profile.setProfileVersion(71);
            profile.setProfileIncarnation("worker-incarnation");

            byte[] legacyBytes = writeLegacyWorkerProfile(serializationService, profile);
            BufferObjectDataOutput currentOutput = serializationService.createObjectDataOutput();
            profile.writeData(currentOutput);
            byte[] currentBytes = currentOutput.toByteArray();
            assertArrayEquals(
                    legacyBytes,
                    currentBytes,
                    "the legacy WorkerProfile payload must not gain trailing version bytes");

            WorkerProfile decodedByNewReader = new WorkerProfile();
            decodedByNewReader.readData(serializationService.createObjectDataInput(legacyBytes));
            assertEquals(worker, decodedByNewReader.getAddress());
            assertEquals(1, decodedByNewReader.getAssignedSlots().length);
            assertEquals(0, decodedByNewReader.getProfileVersion());
            assertNull(decodedByNewReader.getProfileIncarnation());

            WorkerProfile decodedByLegacyReader = new WorkerProfile();
            readLegacyWorkerProfile(
                    serializationService.createObjectDataInput(currentBytes),
                    decodedByLegacyReader);
            assertEquals(worker, decodedByLegacyReader.getAddress());
            assertEquals(1, decodedByLegacyReader.getAssignedSlots().length);
            assertEquals(
                    "slot-sequence", decodedByLegacyReader.getAssignedSlots()[0].getSequence());
            assertEquals(0, decodedByLegacyReader.getProfileVersion());
        } finally {
            serializationService.dispose();
        }
    }

    @Test
    void versionedProfileEnvelopeCarriesOrderingMetadata() throws IOException {
        InternalSerializationService serializationService =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        try {
            Address worker = new Address("127.0.0.1", 5801);
            WorkerProfile profile =
                    new WorkerProfile(
                            worker,
                            new ResourceProfile(),
                            new ResourceProfile(),
                            false,
                            new SlotProfile[0],
                            new SlotProfile[0],
                            Collections.emptyMap());
            VersionedWorkerProfile envelope =
                    new VersionedWorkerProfile(
                            profile, 9L, "worker-incarnation", "worker-member-uuid");
            BufferObjectDataOutput output = serializationService.createObjectDataOutput();
            envelope.writeData(output);

            VersionedWorkerProfile decoded = new VersionedWorkerProfile();
            decoded.readData(serializationService.createObjectDataInput(output.toByteArray()));
            assertEquals(9L, decoded.getProfileVersion());
            assertEquals("worker-incarnation", decoded.getProfileIncarnation());
            assertEquals("worker-member-uuid", decoded.getProfileMemberUuid());
            assertEquals(9L, decoded.asWorkerProfile().getProfileVersion());
            assertEquals("worker-incarnation", decoded.asWorkerProfile().getProfileIncarnation());
            assertEquals("worker-member-uuid", decoded.asWorkerProfile().getProfileMemberUuid());
        } finally {
            serializationService.dispose();
        }
    }

    private static byte[] writeLegacyWorkerProfile(
            InternalSerializationService serializationService, WorkerProfile profile)
            throws IOException {
        BufferObjectDataOutput out = serializationService.createObjectDataOutput();
        out.writeObject(profile.getAddress());
        out.writeObject(profile.getProfile());
        out.writeObject(profile.getUnassignedResource());
        out.writeInt(profile.getAssignedSlots().length);
        for (SlotProfile slot : profile.getAssignedSlots()) {
            out.writeObject(slot);
        }
        out.writeInt(profile.getUnassignedSlots().length);
        for (SlotProfile slot : profile.getUnassignedSlots()) {
            out.writeObject(slot);
        }
        out.writeBoolean(profile.isDynamicSlot());
        out.writeObject(profile.getAttributes());
        out.writeObject(profile.getSystemLoadInfo());
        return out.toByteArray();
    }

    private static void readLegacyWorkerProfile(ObjectDataInput in, WorkerProfile profile)
            throws IOException {
        profile.setAddress(in.readObject());
        profile.setProfile(in.readObject());
        profile.setUnassignedResource(in.readObject());
        SlotProfile[] assignedSlots = new SlotProfile[in.readInt()];
        for (int i = 0; i < assignedSlots.length; i++) {
            assignedSlots[i] = in.readObject();
        }
        profile.setAssignedSlots(assignedSlots);
        SlotProfile[] unassignedSlots = new SlotProfile[in.readInt()];
        for (int i = 0; i < unassignedSlots.length; i++) {
            unassignedSlots[i] = in.readObject();
        }
        profile.setUnassignedSlots(unassignedSlots);
        profile.setDynamicSlot(in.readBoolean());
        profile.setAttributes(in.readObject());
        profile.setSystemLoadInfo(in.readObject());
    }
}
