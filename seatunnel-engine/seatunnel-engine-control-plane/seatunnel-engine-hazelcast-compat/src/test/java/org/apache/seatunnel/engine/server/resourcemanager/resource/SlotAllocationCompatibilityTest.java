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

package org.apache.seatunnel.engine.server.resourcemanager.resource;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerResources;
import org.apache.seatunnel.engine.server.service.slot.SlotAllocationResult;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;

import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;

import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SlotAllocationCompatibilityTest {
    @Test
    void preservesOldAllocationIdentityAndRoutingZoneAcrossTheStoreBoundary() throws Exception {
        Address wireAddress = new Address("fe80::1", 5802);
        wireAddress.setScopeId("2");
        MemberEndpoint endpoint = new MemberEndpoint(wireAddress.getScopedHost(), 5802);
        ResourceProfile capacity = new ResourceProfile(CPU.of(1), Memory.of(128));
        SlotAllocation allocation = SlotAllocation.create(endpoint, 7, capacity, "first");
        allocation.assign(42, "second");
        SlotProfile original = new SlotProfile(wireAddress, 7, capacity, "second");
        original.assign(42);
        Set<SlotAllocation> previousAssignments = new HashSet<>();
        previousAssignments.add(original);
        assertTrue(previousAssignments.contains(allocation));
        assertEquals(allocation, original);
        assertEquals(allocation.hashCode(), original.hashCode());

        WorkerResources worker = new WorkerResources(endpoint);
        worker.setAssignedSlots(new SlotAllocation[] {allocation});
        worker.setUnassignedSlots(new SlotAllocation[0]);
        SlotAndWorkerProfile wire =
                SlotAndWorkerProfile.forWire(new SlotAllocationResult(worker, allocation));
        assertSame(wire.getSlotProfile(), SlotProfile.forWire(wire.getSlotProfile()));
        assertSame(wire.getWorkerProfile(), WorkerProfile.forWire(wire.getWorkerProfile()));
        assertEquals(endpoint, wire.getSlotProfile().workerEndpoint());
        assertEquals(allocation, wire.getWorkerProfile().getAssignedSlots()[0]);
        assertThrows(UnsupportedOperationException.class, () -> wire.getSlotProfile().assign(43));

        allocation.unassigned();
        SlotProfile freed = SlotProfile.forWire(allocation);
        assertEquals(42, freed.getOwnerJobID());
        freed.assign(43, "third");
        assertEquals(43, freed.getOwnerJobID());
        assertFalse(previousAssignments.contains(freed));
    }
}
