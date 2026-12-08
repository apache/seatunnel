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

package org.apache.seatunnel.engine.cluster.lease;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.membership.WorkerMember;
import org.apache.seatunnel.engine.cluster.membership.WorkerMembership;
import org.apache.seatunnel.engine.cluster.membership.WorkerMembershipListener;

import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * {@link WorkerMembership} view over {@link WorkerLeaseManager}.
 *
 * <p>Business code keeps observing join and leave events on the quorum control plane exactly as it
 * does on Hazelcast. The coordinator feeds registrations, heartbeats, transport failures and lease
 * expiry through this facade, which turns them into membership events; the metadata log records the
 * corresponding {@code WorkerRegistered}/{@code WorkerFenced} entries.
 */
@Experimental
public final class LeaseWorkerMembership implements WorkerMembership {

    private final WorkerLeaseManager leases;
    private final List<WorkerMembershipListener> listeners = new CopyOnWriteArrayList<>();

    public LeaseWorkerMembership(WorkerLeaseManager leases) {
        this.leases = Objects.requireNonNull(leases, "leases");
    }

    /**
     * Registers or renews a worker and publishes the resulting membership change.
     *
     * @param workerId stable worker identity
     * @param processInstanceId process identity
     * @param address control-plane address
     * @return the registration decision
     */
    public WorkerLeaseManager.RegistrationResult register(
            String workerId, String processInstanceId, String address) {
        Optional<WorkerMember> previous =
                leases.worker(workerId).map(WorkerLeaseManager.WorkerLeaseState::getMember);
        WorkerLeaseManager.RegistrationResult result =
                leases.register(workerId, processInstanceId, address);
        if (!result.isAccepted()) {
            return result;
        }
        if (result.getReplacedProcessInstanceId() != null) {
            previous.ifPresent(
                    member ->
                            notifyLeft(
                                    member,
                                    "replaced by process instance "
                                            + result.getReplacedProcessInstanceId()));
        }
        boolean renewal =
                previous.isPresent()
                        && result.getReplacedProcessInstanceId() == null
                        && previous.get().getProcessInstanceId().equals(processInstanceId);
        if (!renewal) {
            notifyJoined(workerId, address, processInstanceId);
        }
        return result;
    }

    /**
     * Renews a lease; all heartbeats are routed through here so a transport failure count can be
     * kept in one place.
     *
     * @return whether the heartbeat was accepted
     */
    public WorkerLeaseManager.HeartbeatResult heartbeat(
            String workerId, String processInstanceId, long epoch) {
        return leases.heartbeat(workerId, processInstanceId, epoch);
    }

    /**
     * Records a transport failure and publishes a leave event when it crosses the threshold.
     *
     * @return true when the worker was fenced by this failure
     */
    public boolean reportRpcFailure(String workerId, String processInstanceId, long epoch) {
        return leases.reportRpcFailure(workerId, processInstanceId, epoch)
                .map(this::publish)
                .orElse(false);
    }

    /**
     * Handles a graceful worker shutdown.
     *
     * @return true when the worker was a live member
     */
    public boolean leave(String workerId) {
        return leases.leave(workerId).map(this::publish).orElse(false);
    }

    /**
     * Evaluates all leases and publishes the leave events of expired workers.
     *
     * @return number of workers fenced by this check
     */
    public int expireLeases() {
        int fenced = 0;
        for (WorkerLeaseManager.LeaseExpiry expiry : leases.expireLeases()) {
            publish(expiry);
            fenced++;
        }
        return fenced;
    }

    @Override
    public Collection<WorkerMember> members() {
        return leases.activeMembers();
    }

    @Override
    public Optional<WorkerMember> member(String workerId) {
        return leases.worker(workerId)
                .filter(state -> !state.isFenced())
                .map(WorkerLeaseManager.WorkerLeaseState::getMember);
    }

    @Override
    public void addListener(WorkerMembershipListener listener) {
        listeners.add(Objects.requireNonNull(listener, "listener"));
    }

    @Override
    public boolean removeListener(WorkerMembershipListener listener) {
        return listeners.remove(listener);
    }

    private boolean publish(WorkerLeaseManager.LeaseExpiry expiry) {
        notifyLeft(expiry.getMember(), expiry.getReason() + ": " + expiry.getDetail());
        return true;
    }

    private void notifyJoined(String workerId, String address, String processInstanceId) {
        WorkerMember member = new WorkerMember(workerId, address, processInstanceId);
        for (WorkerMembershipListener listener : listeners) {
            try {
                listener.onWorkerJoined(member);
            } catch (RuntimeException e) {
                org.slf4j.LoggerFactory.getLogger(LeaseWorkerMembership.class)
                        .warn("Worker membership listener failed on join of {}", workerId, e);
            }
        }
    }

    private void notifyLeft(WorkerMember member, String reason) {
        for (WorkerMembershipListener listener : listeners) {
            try {
                listener.onWorkerLeft(member, reason);
            } catch (RuntimeException e) {
                org.slf4j.LoggerFactory.getLogger(LeaseWorkerMembership.class)
                        .warn(
                                "Worker membership listener failed on leave of {}",
                                member.getWorkerId(),
                                e);
            }
        }
    }
}
