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

package org.apache.seatunnel.engine.cluster.membership;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * In-memory {@link WorkerMembership} for local mode and deterministic simulation.
 *
 * <p>A worker id is unique. Registering the same id with a new process instance replaces the old
 * process (left event followed by a join event), matching the control-plane rule that a restarting
 * worker must not wait for its previous lease to expire. Registering the same id with the same
 * process instance is idempotent.
 */
@Experimental
public final class InMemoryWorkerMembership implements WorkerMembership {

    private static final Logger LOG = Logger.getLogger(InMemoryWorkerMembership.class.getName());

    private final Map<String, WorkerMember> members = new ConcurrentHashMap<>();
    private final List<WorkerMembershipListener> listeners = new CopyOnWriteArrayList<>();

    /**
     * Registers or replaces a worker.
     *
     * @param member worker that registered
     * @return true when the visible membership changed
     */
    public boolean join(WorkerMember member) {
        Objects.requireNonNull(member, "member");
        WorkerMember previous = members.put(member.getWorkerId(), member);
        if (member.equals(previous)) {
            return false;
        }
        if (previous != null) {
            notifyLeft(previous, "Replaced by process instance " + member.getProcessInstanceId());
        }
        notifyJoined(member);
        return true;
    }

    /**
     * Removes a worker.
     *
     * @param workerId worker identity
     * @param reason why the worker left
     * @return the removed worker, or empty when it was not a member
     */
    public Optional<WorkerMember> leave(String workerId, String reason) {
        WorkerMember removed = members.remove(workerId);
        if (removed == null) {
            return Optional.empty();
        }
        notifyLeft(removed, reason);
        return Optional.of(removed);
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
