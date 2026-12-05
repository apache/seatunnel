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

import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupAddressOperation;
import java.io.ObjectOutputStream;
import java.io.ByteArrayOutputStream;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.internal.serialization.impl.HeapData;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Objects;

/** Exchanges the original slot and worker payloads with the upgraded serializer in a separate JVM. */
public final class LegacySlotProfileProbe {
    public static void main(String[] args) throws Exception {
        InternalSerializationService serialization =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        try {
            Path file = Path.of(args[1]);
            verifyTaskLocation(serialization, file.resolveSibling("release-task-location.bin"), "write".equals(args[0]));
            Address worker = new Address("fe80::1", 5802);
            worker.setScopeId("2");
            ResourceProfile capacity = new ResourceProfile(CPU.of(2), Memory.of(1024));
            SlotProfile used = new SlotProfile(worker, 4, capacity, "previous");
            used.assign(812L, "allocation");
            Address otherScope = new Address("fe80::1", 5802);
            otherScope.setScopeId("3");
            SlotProfile sameId = new SlotProfile(otherScope, 4, capacity, "allocation");
            if (!used.equals(sameId) || used.hashCode() != Objects.hash(worker, 4, "allocation")) {
                throw new AssertionError("The original allocation key changed for a scoped IPv6 member");
            }
            SlotProfile free = new SlotProfile(worker, 8, capacity, "free");
            WorkerProfile snapshot = new WorkerProfile(worker, capacity, capacity, true,
                    new SlotProfile[] {used}, new SlotProfile[] {free}, Collections.singletonMap("rack", "a"));
            snapshot.setSystemLoadInfo(new SystemLoadInfo(0.25, 0.75));
            SlotAndWorkerProfile result = new SlotAndWorkerProfile(snapshot, used);
            verifyMapStoreEncoding(file.resolveSibling("slot-profiles-mapstore.bin"), used,
                    "write".equals(args[0]));
            byte[] encoded = serialization.toData(result).toByteArray();
            if ("write".equals(args[0])) {
                Files.write(file, encoded);
                return;
            }
            byte[] released = Files.readAllBytes(file);
            if (!Arrays.equals(released, encoded)) {
                throw new AssertionError("The upgraded slot/worker payload differs from SeaTunnel 3.1.0");
            }
            SlotAndWorkerProfile decoded = serialization.toObject(new HeapData(released));
            SlotProfile allocation = decoded.getSlotProfile();
            WorkerProfile resources = decoded.getWorkerProfile();
            if (allocation.getOwnerJobID() != 812L || !allocation.equals(used)
                    || !"allocation".equals(allocation.getSequence()) || !resources.isDynamicSlot()
                    || resources.getAssignedSlots()[0].getSlotID() != 4
                    || resources.getUnassignedSlots()[0].getSlotID() != 8
                    || resources.getProfile().getCpu().getCore() != 2
                    || resources.getUnassignedResource().getHeapMemory().getBytes() != 1024
                    || !"a".equals(resources.getAttributes().get("rack"))
                    || resources.getSystemLoadInfo().getCpuPercentage() != 0.75) {
                throw new AssertionError("The 3.1.0 worker and allocation state did not survive decoding");
            }
            allocation.unassigned();
            allocation.assign(913L, "replacement");
            if (allocation.getOwnerJobID() != 913L || !"replacement".equals(allocation.getSequence())) {
                throw new AssertionError("A released allocation could not be reassigned");
            }
        } finally {
            serialization.dispose();
        }
    }

    private static void verifyTaskLocation(InternalSerializationService service, Path fixture, boolean write) throws Exception {
        TaskLocation location = new TaskLocation(new TaskGroupLocation(812L, 2, 3L), 4, 7);
        GetTaskGroupAddressOperation request = new GetTaskGroupAddressOperation(location);
        byte[] frame = service.toData(request).toByteArray();
        Path embedded = fixture.resolveSibling("release-embedded-task.bin");
        if (write) {
            Files.write(fixture, frame);
            Files.write(embedded, javaBytes(location));
            return;
        }
        byte[] released = Files.readAllBytes(fixture);
        GetTaskGroupAddressOperation decoded = service.toObject(new HeapData(released));
        java.lang.reflect.Field field = decoded.getClass().getDeclaredField("taskLocation");
        field.setAccessible(true);
        TaskLocation restored = (TaskLocation) field.get(decoded);
        if (!Arrays.equals(frame, released) || !location.equals(restored)
                || !restored.equals(location) || location.hashCode() != restored.hashCode()
                || !Arrays.equals(Files.readAllBytes(embedded), javaBytes(restored))) {
            throw new AssertionError("Released task ID, nested Java data or operation frame changed");
        }
    }

    private static byte[] javaBytes(Object value) throws Exception {
        ByteArrayOutputStream data = new ByteArrayOutputStream();
        try (ObjectOutputStream objects = new ObjectOutputStream(data)) {
            objects.writeObject(value);
        }
        return data.toByteArray();
    }

    private static void verifyMapStoreEncoding(Path fixture, SlotProfile used, boolean write) throws Exception {
        TaskGroupLocation group = new TaskGroupLocation(812L, 1, 2L);
        HashMap<TaskGroupLocation, SlotProfile> slots = new HashMap<>();
        slots.put(group, used);
        ProtoStuffSerializer serializer = new ProtoStuffSerializer();
        byte[] encoded = serializer.serialize(slots);
        if (write) {
            Files.write(fixture, encoded);
            return;
        }
        byte[] released = Files.readAllBytes(fixture);
        if (!Arrays.equals(released, encoded)) {
            throw new AssertionError("The 3.1.0 slot MapStore representation changed");
        }
        SlotProfile persisted = (SlotProfile) serializer.deserialize(released, HashMap.class).get(group);
        if (!used.equals(persisted) || persisted.getOwnerJobID() != 812L
                || !used.getWorker().getScopedHost().equals(persisted.getWorker().getScopedHost())
                || persisted.getResourceProfile().getHeapMemory().getBytes() != 1024) {
            throw new AssertionError("The released allocation was not restored from its MapStore bytes");
        }
        try {
            persisted.assign(913L);
        } catch (UnsupportedOperationException expected) {
            return;
        }
        throw new AssertionError("The persisted allocation lost its assigned state");
    }
}
