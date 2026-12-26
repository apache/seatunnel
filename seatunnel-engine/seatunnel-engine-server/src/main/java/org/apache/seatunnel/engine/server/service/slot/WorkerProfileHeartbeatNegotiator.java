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

import com.hazelcast.cluster.Address;

import java.util.Objects;
import java.util.UUID;

/**
 * Decides which heartbeat payload a worker may send to the current master.
 *
 * <p>The first heartbeat is always the unchanged legacy payload. A version-aware master advertises
 * the versioned protocol in its response; older masters return no response and keep every worker on
 * the legacy format. The advertisement is bound to the master member identity, so a master switch
 * or rollback probes again with the legacy payload.
 */
final class WorkerProfileHeartbeatNegotiator {

    private Address masterAddress;

    private UUID masterUuid;

    private boolean versionedProfileSupported;

    synchronized boolean useVersionedProfile(Address master, UUID masterMemberUuid) {
        return versionedProfileSupported
                && master != null
                && masterMemberUuid != null
                && Objects.equals(masterAddress, master)
                && Objects.equals(masterUuid, masterMemberUuid);
    }

    synchronized void onLegacyHeartbeatResponse(
            Object response, Address master, UUID masterMemberUuid) {
        masterAddress = master;
        masterUuid = masterMemberUuid;
        versionedProfileSupported =
                master != null
                        && masterMemberUuid != null
                        && response instanceof Number
                        && ((Number) response).intValue()
                                >= WorkerHeartbeatOperation.SUPPORTED_PROFILE_VERSION;
    }

    synchronized void onVersionedHeartbeatFailure() {
        versionedProfileSupported = false;
    }
}
