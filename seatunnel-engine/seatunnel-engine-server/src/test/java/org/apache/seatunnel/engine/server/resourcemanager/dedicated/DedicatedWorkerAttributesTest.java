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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DedicatedWorkerAttributesTest {

    @Test
    void describesAnAgentWithItsHostCapacity() {
        Map<String, String> attributes = DedicatedWorkerAttributes.agent(8192);

        assertTrue(DedicatedWorkerAttributes.isAgent(attributes));
        assertFalse(DedicatedWorkerAttributes.isDedicatedWorker(attributes));
        assertEquals(8192, DedicatedWorkerAttributes.hostCapacityMb(attributes));
        assertEquals(-1L, DedicatedWorkerAttributes.ownerJobId(attributes));
        assertNull(DedicatedWorkerAttributes.resourceId(attributes));
    }

    @Test
    void describesAChildWorkerWithItsOwner() {
        Map<String, String> attributes = DedicatedWorkerAttributes.worker(42L, "42-1");

        assertTrue(DedicatedWorkerAttributes.isDedicatedWorker(attributes));
        assertFalse(DedicatedWorkerAttributes.isAgent(attributes));
        assertEquals(42L, DedicatedWorkerAttributes.ownerJobId(attributes));
        assertEquals("42-1", DedicatedWorkerAttributes.resourceId(attributes));
        assertEquals(-1, DedicatedWorkerAttributes.hostCapacityMb(attributes));
    }

    @Test
    void sharedWorkersWithoutAttributesBelongToNoDedicatedJob() {
        assertFalse(DedicatedWorkerAttributes.isAgent(null));
        assertFalse(DedicatedWorkerAttributes.isDedicatedWorker(Collections.emptyMap()));
        assertEquals(-1L, DedicatedWorkerAttributes.ownerJobId(null));
        assertEquals(-1L, DedicatedWorkerAttributes.ownerJobId(Collections.emptyMap()));
        assertNull(DedicatedWorkerAttributes.resourceId(null));
        assertEquals(-1, DedicatedWorkerAttributes.hostCapacityMb(Collections.emptyMap()));
    }

    @Test
    void aWorkerRoleCannotBecomeAnAgentThroughExtraAttributes() {
        Map<String, String> attributes = new HashMap<>();
        attributes.put(DedicatedWorkerAttributes.ROLE, DedicatedWorkerAttributes.ROLE_WORKER);
        attributes.put(DedicatedWorkerAttributes.HOST_CAPACITY_MB, "16384");

        assertFalse(DedicatedWorkerAttributes.isAgent(attributes));
        assertEquals(-1, DedicatedWorkerAttributes.hostCapacityMb(attributes));
    }

    @Test
    void malformedOwnershipNeverMatchesAJob() {
        Map<String, String> attributes = new HashMap<>();
        attributes.put(DedicatedWorkerAttributes.ROLE, DedicatedWorkerAttributes.ROLE_WORKER);
        attributes.put(DedicatedWorkerAttributes.OWNER_JOB_ID, "not-a-job");

        assertEquals(-1L, DedicatedWorkerAttributes.ownerJobId(attributes));
    }

    @Test
    void rejectsAWorkerWithoutAnOwnerOrIdentity() {
        assertThrows(
                IllegalArgumentException.class, () -> DedicatedWorkerAttributes.worker(0L, "0-1"));
        assertThrows(
                IllegalArgumentException.class, () -> DedicatedWorkerAttributes.worker(1L, " "));
    }
}
