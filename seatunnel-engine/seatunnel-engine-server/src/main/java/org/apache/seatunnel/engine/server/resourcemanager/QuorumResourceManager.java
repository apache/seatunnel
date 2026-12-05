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

package org.apache.seatunnel.engine.server.resourcemanager;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.membership.WorkerMember;
import org.apache.seatunnel.engine.cluster.membership.WorkerMembership;
import org.apache.seatunnel.engine.cluster.membership.WorkerMembershipListener;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.SyncWorkerProfileOperation;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.rpc.WorkerRpcTransport;

import com.hazelcast.cluster.Address;
import lombok.extern.slf4j.Slf4j;

import java.net.UnknownHostException;
import java.util.Objects;

/**
 * Resource manager of a coordinator that runs without Hazelcast.
 *
 * <p>Workers are taken from the control plane's {@link WorkerMembership} instead of a Hazelcast
 * member view, and every worker call goes through the {@link WorkerRpcTransport} the coordinator
 * was assembled with. Slot allocation itself is the shared code: the worker address stored in a
 * slot profile is its engine RPC endpoint, which the transport knows how to reach.
 *
 * <p>Registration is driven by membership events. On a worker join the coordinator asks the worker
 * for its slot profile; on a leave the stale profile is dropped so it cannot be scheduled again.
 */
@Experimental
@Slf4j
public final class QuorumResourceManager extends AbstractResourceManager {

    private final WorkerMembership membership;

    private final WorkerMembershipListener membershipListener =
            new WorkerMembershipListener() {
                @Override
                public void onWorkerJoined(WorkerMember member) {
                    register(member);
                }

                @Override
                public void onWorkerLeft(WorkerMember member, String reason) {
                    getRegisterWorker().remove(address(member.getAddress()));
                    log.info(
                            "Worker {} left the quorum control plane: {}",
                            member.getWorkerId(),
                            reason);
                }
            };

    /**
     * Creates an uninitialized manager.
     *
     * <p>The manager has no Hazelcast node engine; the membership and the transport are the whole
     * of its control-plane view.
     *
     * @param engineConfig engine configuration that selects the allocation strategy
     * @param membership workers the control plane currently considers alive
     * @param workerRpcTransport transport that reaches those workers
     */
    public QuorumResourceManager(
            EngineConfig engineConfig,
            WorkerMembership membership,
            WorkerRpcTransport workerRpcTransport) {
        super(null, engineConfig);
        this.membership = Objects.requireNonNull(membership, "membership");
        setWorkerRpcTransport(Objects.requireNonNull(workerRpcTransport, "workerRpcTransport"));
    }

    @Override
    public synchronized void init() {
        for (WorkerMember member : membership.members()) {
            register(member);
        }
        membership.addListener(membershipListener);
    }

    @Override
    protected void closeResourceManager() {
        membership.removeListener(membershipListener);
    }

    @Override
    protected boolean isWorkerAlive(Address address) {
        for (WorkerMember member : membership.members()) {
            if (address(member.getAddress()).equals(address)) {
                return true;
            }
        }
        return false;
    }

    private void register(WorkerMember member) {
        Address address = address(member.getAddress());
        try {
            WorkerProfile profile =
                    (WorkerProfile) sendToMember(new SyncWorkerProfileOperation(), address).join();
            if (profile == null) {
                log.warn(
                        "Worker {} at {} answered the profile request with no slot profile",
                        member.getWorkerId(),
                        member.getAddress());
                return;
            }
            getRegisterWorker().put(address, profile);
            log.info(
                    "Registered worker {} at {} with {} slot(s)",
                    member.getWorkerId(),
                    profile.getAddress(),
                    profile.getAssignedSlots() == null ? 0 : profile.getAssignedSlots().length);
        } catch (RuntimeException e) {
            log.error(
                    "Could not read the slot profile of worker {} at {}: {}",
                    member.getWorkerId(),
                    member.getAddress(),
                    e.getMessage(),
                    e);
        }
    }

    /**
     * Parses the {@code host:port} address a worker registered with.
     *
     * <p>The port is the worker's engine RPC port, which is what the coordinator calls; the
     * Hazelcast address type is reused only as a host/port pair that slot profiles already carry.
     *
     * @param workerAddress address reported by the membership
     * @return address the transport can reach
     */
    private static Address address(String workerAddress) {
        int separator = workerAddress.lastIndexOf(':');
        if (separator <= 0 || separator == workerAddress.length() - 1) {
            throw new IllegalArgumentException(
                    "Worker address must be host:port, but was '" + workerAddress + "'");
        }
        String host = workerAddress.substring(0, separator);
        int port = Integer.parseInt(workerAddress.substring(separator + 1));
        try {
            return new Address(host, port);
        } catch (UnknownHostException e) {
            throw new IllegalArgumentException(
                    "Worker address '" + workerAddress + "' cannot be resolved", e);
        }
    }
}
