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

package org.apache.seatunnel.engine.cluster.hazelcast;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.membership.WorkerMember;
import org.apache.seatunnel.engine.cluster.membership.WorkerMembership;
import org.apache.seatunnel.engine.cluster.membership.WorkerMembershipListener;

import com.hazelcast.cluster.Cluster;
import com.hazelcast.cluster.Member;
import com.hazelcast.cluster.MembershipEvent;
import com.hazelcast.cluster.MembershipListener;
import com.hazelcast.core.HazelcastInstance;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * {@link WorkerMembership} fed by the Hazelcast member view.
 *
 * <p>Lite members are clients and never run tasks, so they are not workers. A member's address is
 * its worker id and its member UUID is the process instance id, which changes when the process
 * restarts with the same address.
 */
@Experimental
public final class HazelcastWorkerMembership implements WorkerMembership, AutoCloseable {

    private static final Logger LOG = Logger.getLogger(HazelcastWorkerMembership.class.getName());

    private final Cluster cluster;
    private final Map<String, WorkerMember> members = new ConcurrentHashMap<>();
    private final List<WorkerMembershipListener> listeners = new CopyOnWriteArrayList<>();
    private final UUID listenerId;

    /**
     * Subscribes to one Hazelcast cluster.
     *
     * @param hazelcastInstance member that hosts the engine
     */
    public HazelcastWorkerMembership(HazelcastInstance hazelcastInstance) {
        Objects.requireNonNull(hazelcastInstance, "hazelcastInstance");
        this.cluster = hazelcastInstance.getCluster();
        for (Member member : cluster.getMembers()) {
            WorkerMember worker = toWorker(member);
            if (worker != null) {
                members.put(worker.getWorkerId(), worker);
            }
        }
        this.listenerId =
                cluster.addMembershipListener(
                        new MembershipListener() {
                            @Override
                            public void memberAdded(MembershipEvent membershipEvent) {
                                WorkerMember worker = toWorker(membershipEvent.getMember());
                                if (worker == null) {
                                    return;
                                }
                                WorkerMember previous = members.put(worker.getWorkerId(), worker);
                                if (previous != null && !previous.equals(worker)) {
                                    notifyLeft(
                                            previous,
                                            "Replaced by process instance "
                                                    + worker.getProcessInstanceId());
                                }
                                if (!worker.equals(previous)) {
                                    notifyJoined(worker);
                                }
                            }

                            @Override
                            public void memberRemoved(MembershipEvent membershipEvent) {
                                WorkerMember worker = toWorker(membershipEvent.getMember());
                                if (worker == null) {
                                    return;
                                }
                                WorkerMember removed = members.remove(worker.getWorkerId());
                                if (removed != null) {
                                    notifyLeft(removed, "Hazelcast member left the cluster");
                                }
                            }
                        });
    }

    @Override
    public Collection<WorkerMember> members() {
        return Collections.unmodifiableList(new ArrayList<>(members.values()));
    }

    @Override
    public Optional<WorkerMember> member(String workerId) {
        if (workerId == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(members.get(workerId));
    }

    @Override
    public void addListener(WorkerMembershipListener listener) {
        listeners.add(Objects.requireNonNull(listener, "listener"));
    }

    @Override
    public boolean removeListener(WorkerMembershipListener listener) {
        return listeners.remove(listener);
    }

    /** Unsubscribes from Hazelcast. Safe to call repeatedly. */
    @Override
    public void close() {
        cluster.removeMembershipListener(listenerId);
    }

    private static WorkerMember toWorker(Member member) {
        if (member == null || member.isLiteMember()) {
            return null;
        }
        String address = String.valueOf(member.getAddress());
        return new WorkerMember(address, address, member.getUuid().toString());
    }

    private void notifyJoined(WorkerMember member) {
        for (WorkerMembershipListener listener : listeners) {
            try {
                listener.onWorkerJoined(member);
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "Worker membership listener failed on join of " + member, e);
            }
        }
    }

    private void notifyLeft(WorkerMember member, String reason) {
        for (WorkerMembershipListener listener : listeners) {
            try {
                listener.onWorkerLeft(member, reason);
            } catch (RuntimeException e) {
                LOG.log(
                        Level.WARNING,
                        "Worker membership listener failed on leave of " + member,
                        e);
            }
        }
    }
}
