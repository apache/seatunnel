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

import org.apache.seatunnel.engine.server.resourcemanager.opeartion.WorkerHeartbeatOperation;

import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerProfileHeartbeatNegotiatorTest {

    @Test
    void legacyMasterNeverEnablesVersionedHeartbeats() throws Exception {
        WorkerProfileHeartbeatNegotiator negotiator = new WorkerProfileHeartbeatNegotiator();
        Address master = new Address("127.0.0.1", 5801);
        UUID masterUuid = UUID.randomUUID();

        negotiator.onLegacyHeartbeatResponse(null, master, masterUuid);

        assertFalse(negotiator.useVersionedProfile(master, masterUuid));
    }

    @Test
    void capabilityIsBoundToTheAdvertisingMaster() throws Exception {
        WorkerProfileHeartbeatNegotiator negotiator = new WorkerProfileHeartbeatNegotiator();
        Address master = new Address("127.0.0.1", 5801);
        UUID masterUuid = UUID.randomUUID();
        negotiator.onLegacyHeartbeatResponse(
                WorkerHeartbeatOperation.SUPPORTED_PROFILE_VERSION, master, masterUuid);

        assertTrue(negotiator.useVersionedProfile(master, masterUuid));
        assertFalse(negotiator.useVersionedProfile(new Address("127.0.0.1", 5802), masterUuid));
        assertFalse(negotiator.useVersionedProfile(master, UUID.randomUUID()));
    }

    @Test
    void failedVersionedHeartbeatFallsBackToLegacyProbe() throws Exception {
        WorkerProfileHeartbeatNegotiator negotiator = new WorkerProfileHeartbeatNegotiator();
        Address master = new Address("127.0.0.1", 5801);
        UUID masterUuid = UUID.randomUUID();
        negotiator.onLegacyHeartbeatResponse(
                WorkerHeartbeatOperation.SUPPORTED_PROFILE_VERSION, master, masterUuid);

        negotiator.onVersionedHeartbeatFailure();

        assertFalse(negotiator.useVersionedProfile(master, masterUuid));
    }
}
