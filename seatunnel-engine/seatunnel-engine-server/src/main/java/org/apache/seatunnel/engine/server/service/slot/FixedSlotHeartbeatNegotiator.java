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
import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.Logger;

import java.util.Objects;
import java.util.UUID;

/**
 * Decides which on-wire format a fixed-slot Worker uses for its heartbeat.
 *
 * <p>The compact fixed-slot heartbeat is an additional operation type, so a destination that does
 * not know the type rejects the operation before it reaches the resource manager. The format is
 * therefore only used for a master that advertised that it can decode it. The advertisement travels
 * as the response of a heartbeat, which keeps the first heartbeat of every connection in the legacy
 * format that every release understands:
 *
 * <ul>
 *   <li>an older master returns no response, so the Worker keeps the legacy payload;
 *   <li>a master of this release returns {@link WorkerHeartbeatOperation#COMPACT_HEARTBEAT_VERSION}
 *       and the Worker switches to the compact payload from the next heartbeat on;
 *   <li>the capability is bound to the master member that advertised it, so an active-master switch
 *       or a rollback to an older master re-probes with the legacy payload instead of assuming the
 *       previous master's codec;
 *   <li>a failed heartbeat forgets the advertisement, so a rejected compact operation falls back to
 *       the legacy payload instead of retrying a format the destination may not decode.
 * </ul>
 *
 * <p>The state is process-local and never persisted: a restarted Worker simply starts with the
 * legacy payload again.
 */
public class FixedSlotHeartbeatNegotiator {

    private static final ILogger LOGGER = Logger.getLogger(FixedSlotHeartbeatNegotiator.class);

    private Address masterAddress;

    private UUID masterUuid;

    private boolean compactAdvertised;

    /**
     * Whether the next heartbeat to the given master may use the compact payload.
     *
     * @param master address of the current active master, or null when it is not known yet
     * @param masterUuid identity of the current active master member, or null when it is not known
     *     yet
     * @return true only when this exact master member advertised the compact codec
     */
    public synchronized boolean useCompactPayload(Address master, UUID masterUuid) {
        return compactAdvertised
                && master != null
                && masterUuid != null
                && Objects.equals(masterAddress, master)
                && Objects.equals(this.masterUuid, masterUuid);
    }

    /**
     * Records the codec version a master answered with.
     *
     * <p>A missing or older version keeps the legacy payload: it is the format every release
     * decodes, and the compact format only saves bandwidth.
     *
     * @param supportedVersion advertised codec version, or null when the master advertised none
     * @param master address of the master that answered
     * @param masterUuid identity of the master member that answered
     */
    public synchronized void onHeartbeatResponse(
            Integer supportedVersion, Address master, UUID masterUuid) {
        this.masterAddress = master;
        this.masterUuid = masterUuid;
        boolean advertised =
                master != null
                        && masterUuid != null
                        && supportedVersion != null
                        && supportedVersion >= WorkerHeartbeatOperation.COMPACT_HEARTBEAT_VERSION;
        if (advertised != compactAdvertised) {
            LOGGER.info(
                    String.format(
                            "Heartbeat codec of master %s changed to %s",
                            master, advertised ? "compact fixed-slot" : "legacy"));
        }
        this.compactAdvertised = advertised;
    }

    /**
     * Forgets the advertised codec after a heartbeat could not be delivered or decoded.
     *
     * <p>The failure may be a destination that cannot decode the compact operation, so the next
     * attempt uses the payload every release understands.
     */
    public synchronized void onHeartbeatFailure() {
        if (compactAdvertised) {
            LOGGER.info(
                    "Heartbeat codec falls back to the legacy payload after a failed heartbeat");
        }
        compactAdvertised = false;
    }
}
