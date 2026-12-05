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

package org.apache.seatunnel.engine.server.service.slot;

import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.DedicatedWorkerAttributes;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QuorumSlotServiceTest {

    @Test
    void advertisesRegistrationAttributesOnTheWorkerProfile() throws Exception {
        QuorumSlotService slotService = fixedSlotService(2);
        Map<String, String> attributes = DedicatedWorkerAttributes.agent(8192);
        slotService.setAttributes(attributes);

        slotService.init();
        WorkerProfile profile = slotService.getWorkerProfile();

        assertEquals(attributes, profile.getAttributes());
        assertEquals(2, profile.getUnassignedSlots().length);
        assertFalse(profile.isDynamicSlot());
        assertTrue(
                slotService
                        .getWorkerProfile()
                        .getAttributes()
                        .containsKey("seatunnel.dedicated.role"));
    }

    @Test
    void copiesAttributesSoLaterCallerChangesCannotAlterARegisteredProfile() throws Exception {
        QuorumSlotService slotService = fixedSlotService(1);
        Map<String, String> attributes = new HashMap<>();
        attributes.put(DedicatedWorkerAttributes.ROLE, DedicatedWorkerAttributes.ROLE_AGENT);
        slotService.setAttributes(attributes);

        attributes.clear();
        slotService.init();

        assertEquals(
                DedicatedWorkerAttributes.ROLE_AGENT,
                slotService.getWorkerProfile().getAttributes().get(DedicatedWorkerAttributes.ROLE));
    }

    @Test
    void aSlotlessAgentNeverOffersASlot() throws Exception {
        SlotServiceConfig config = dynamicSlotConfig();
        QuorumSlotService slotService =
                new QuorumSlotService(new Address("127.0.0.1", 5801), null, config);
        slotService.setAttributes(DedicatedWorkerAttributes.agent(8192));
        slotService.markSlotless();

        slotService.init();

        WorkerProfile profile = slotService.getWorkerProfile();
        assertEquals(0, profile.getUnassignedSlots().length);
        assertFalse(profile.isDynamicSlot(), "An agent must not be selectable as a worker");
        assertNull(
                slotService
                        .requestSlot(1, new ResourceProfile(CPU.of(1), Memory.of(1024)))
                        .getSlotProfile());
    }

    private static QuorumSlotService fixedSlotService(int slots) throws Exception {
        SlotServiceConfig config = new SlotServiceConfig();
        config.setDynamicSlot(false);
        config.setSlotNum(slots);
        return new QuorumSlotService(new Address("127.0.0.1", 5801), null, config);
    }

    private static SlotServiceConfig dynamicSlotConfig() {
        SlotServiceConfig config = new SlotServiceConfig();
        config.setDynamicSlot(true);
        return config;
    }
}
