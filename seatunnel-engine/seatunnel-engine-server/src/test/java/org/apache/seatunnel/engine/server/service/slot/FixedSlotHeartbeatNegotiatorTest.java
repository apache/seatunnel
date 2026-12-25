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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;

import java.util.UUID;

/**
 * Verifies the mixed-version safety of the fixed-slot heartbeat format.
 *
 * <p>Coverage: a Worker starts with the legacy payload and keeps it while the destination does not
 * advertise the codec; a master of this release switches the Worker to the compact payload; an
 * active-master switch or a rollback re-probes with the legacy payload because the capability is
 * bound to the member that advertised it; and a failed heartbeat forgets the advertisement.
 */
class FixedSlotHeartbeatNegotiatorTest {

    private static final Address MASTER = masterAddress("127.0.0.1", 5801);

    private static final UUID MASTER_UUID = UUID.randomUUID();

    private static Address masterAddress(String host, int port) {
        try {
            return new Address(host, port);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void keepsTheLegacyPayloadUntilTheMasterAdvertisesTheCodec() {
        FixedSlotHeartbeatNegotiator negotiator = new FixedSlotHeartbeatNegotiator();

        Assertions.assertFalse(
                negotiator.useCompactPayload(MASTER, MASTER_UUID),
                "a Worker must start with the payload every release decodes");

        // An older master answers the heartbeat with no codec version.
        negotiator.onHeartbeatResponse(null, MASTER, MASTER_UUID);

        Assertions.assertFalse(
                negotiator.useCompactPayload(MASTER, MASTER_UUID),
                "an older master must keep the legacy payload");
    }

    @Test
    void usesTheCompactPayloadOnlyForTheMasterThatAdvertisedIt() {
        FixedSlotHeartbeatNegotiator negotiator = new FixedSlotHeartbeatNegotiator();
        negotiator.onHeartbeatResponse(
                WorkerHeartbeatOperation.COMPACT_HEARTBEAT_VERSION, MASTER, MASTER_UUID);

        Assertions.assertTrue(negotiator.useCompactPayload(MASTER, MASTER_UUID));
        Assertions.assertFalse(
                negotiator.useCompactPayload(masterAddress("127.0.0.1", 5901), MASTER_UUID),
                "another master must be probed with the legacy payload first");
    }

    @Test
    void reprobesWithTheLegacyPayloadAfterMasterSwitchOrRollback() {
        FixedSlotHeartbeatNegotiator negotiator = new FixedSlotHeartbeatNegotiator();
        negotiator.onHeartbeatResponse(
                WorkerHeartbeatOperation.COMPACT_HEARTBEAT_VERSION, MASTER, MASTER_UUID);

        // A different member at the same address: a restarted master, possibly an older release.
        UUID restartedMasterUuid = UUID.randomUUID();
        Assertions.assertFalse(
                negotiator.useCompactPayload(MASTER, restartedMasterUuid),
                "a restarted master must be probed with the legacy payload");

        // The new member turns out to be an older release and answers nothing.
        negotiator.onHeartbeatResponse(null, MASTER, restartedMasterUuid);
        Assertions.assertFalse(negotiator.useCompactPayload(MASTER, restartedMasterUuid));
    }

    @Test
    void fallsBackToTheLegacyPayloadAfterAFailedHeartbeat() {
        FixedSlotHeartbeatNegotiator negotiator = new FixedSlotHeartbeatNegotiator();
        negotiator.onHeartbeatResponse(
                WorkerHeartbeatOperation.COMPACT_HEARTBEAT_VERSION, MASTER, MASTER_UUID);
        Assertions.assertTrue(negotiator.useCompactPayload(MASTER, MASTER_UUID));

        // A rejected or undelivered heartbeat may mean the destination cannot decode the payload.
        negotiator.onHeartbeatFailure();

        Assertions.assertFalse(
                negotiator.useCompactPayload(MASTER, MASTER_UUID),
                "a failed heartbeat must fall back to the legacy payload");
    }

    @Test
    void ignoresAnAdvertisementWithNoMemberIdentity() {
        FixedSlotHeartbeatNegotiator negotiator = new FixedSlotHeartbeatNegotiator();
        negotiator.onHeartbeatResponse(
                WorkerHeartbeatOperation.COMPACT_HEARTBEAT_VERSION, MASTER, null);
        Assertions.assertFalse(negotiator.useCompactPayload(MASTER, null));
        Assertions.assertFalse(negotiator.useCompactPayload(MASTER, MASTER_UUID));
    }

    @Test
    void keepsTheLegacyPayloadWhenTheMasterIsNotKnownYet() {
        FixedSlotHeartbeatNegotiator negotiator = new FixedSlotHeartbeatNegotiator();
        negotiator.onHeartbeatResponse(
                WorkerHeartbeatOperation.COMPACT_HEARTBEAT_VERSION, MASTER, MASTER_UUID);

        Assertions.assertFalse(negotiator.useCompactPayload(null, null));
    }
}
