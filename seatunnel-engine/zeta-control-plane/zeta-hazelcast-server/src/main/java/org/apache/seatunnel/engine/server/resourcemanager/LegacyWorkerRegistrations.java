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

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastClusterMembership;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberMap;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.services.MembershipServiceEvent;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;

/** The SeaTunnel 3.1 live registry and membership callbacks. @param <V> worker profile type */
public interface LegacyWorkerRegistrations<V> {
    /**
     * Exposes the existing live worker registry indexed by Hazelcast address.
     *
     * <p>The map can change concurrently with heartbeats and membership callbacks. Callers should
     * treat it and the contained profiles as read-only observations; direct mutation bypasses the
     * manager's registration and worker-state handling.
     *
     * @return the manager-owned concurrent registry, not a detached snapshot
     */
    default ConcurrentMap<Address, V> getRegisterWorker() {
        return new HazelcastMemberMap<>(registeredWorkerEndpoints());
    }

    /** Returns the live registry owned by a scheduler using engine endpoints. */
    default ConcurrentMap<MemberEndpoint, V> registeredWorkerEndpoints() {
        throw new UnsupportedOperationException(
                "This resource manager exposes only its 3.1 worker registry");
    }

    /**
     * Copies the current worker registrations for diagnostics. A heartbeat can update a profile
     * during the copy. The returned map is detached; profile values are shared.
     *
     * @return a snapshot keyed by advertised endpoint, or null for an unavailable registry
     */
    default Map<MemberEndpoint, V> snapshotRegisteredWorkers() {
        ConcurrentMap<Address, V> legacy = getRegisterWorker();
        if (legacy == null) {
            return null;
        }
        Map<MemberEndpoint, V> snapshot = new HashMap<>();
        legacy.forEach(
                (address, worker) ->
                        snapshot.put(HazelcastClusterMembership.endpoint(address), worker));
        return snapshot;
    }

    /**
     * Removes a departed member from the master's worker registry.
     *
     * <p>This handles Engine membership only. Job failover and application-level process cleanup
     * belong to their respective lifecycle owners.
     *
     * @param event Hazelcast membership callback identifying the departed member
     */
    default void memberRemoved(MembershipServiceEvent event) {
        memberRemoved(HazelcastClusterMembership.endpoint(event.getMember().getAddress()));
    }

    /**
     * Removes one worker from scheduling after the coordinator observes its departure.
     *
     * @param endpoint advertised endpoint reported by the cluster membership callback
     */
    default void memberRemoved(MemberEndpoint endpoint) {
        getRegisterWorker().remove(HazelcastClusterMembership.address(endpoint));
    }
}
