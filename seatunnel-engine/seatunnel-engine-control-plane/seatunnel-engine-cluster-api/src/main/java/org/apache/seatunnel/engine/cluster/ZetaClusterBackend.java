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

package org.apache.seatunnel.engine.cluster;

import org.apache.seatunnel.engine.cluster.metrics.ClusterMetricCollector;

import java.util.Map;
import java.util.function.Consumer;

/**
 * Cluster services for a running engine member.
 *
 * <p>The membership methods inspect the backend's current local view. The view can change between a
 * lookup and a subsequent RPC, so a positive membership check neither reserves a member nor
 * guarantees delivery. The launcher owns the underlying node and supplies these services after
 * initialization.
 */
public interface ZetaClusterBackend extends ClusterMembership, CoordinatorElection {
    /**
     * Native cluster views are owned by the launcher. Independently started elections override
     * this.
     */
    @Override
    default void close() {}

    /**
     * Publishes the bound RPC port as part of this member incarnation's join metadata, before other
     * members can send it engine commands. Called once during startup for a separate carrier.
     *
     * @param port the port on the advertised member host where the RPC listener is already bound
     * @param certificateFingerprint SHA-256 fingerprint of this member's TLS leaf certificate, or
     *     null when the transport authenticates cluster member addresses directly
     */
    default void advertiseRpcListener(int port, String certificateFingerprint) {
        throw new UnsupportedOperationException(
                "This cluster backend cannot advertise RPC endpoints");
    }

    /**
     * Looks up the current incarnation's advertised RPC listener for a cluster endpoint.
     *
     * @param member destination in the cluster membership view
     * @return the advertised RPC endpoint
     * @throws IllegalStateException when the member has left or has no compatible RPC listener
     */
    default MemberEndpoint rpcEndpoint(MemberEndpoint member) {
        throw new IllegalStateException("No RPC endpoint registered for " + member);
    }

    /**
     * Looks up the TLS identity of the current member at the given cluster endpoint. An in-band
     * carrier authenticates the calling member directly and returns null.
     *
     * @throws IllegalStateException if a separate listener has no unique identity in this view
     */
    default String rpcCertificateFingerprint(MemberEndpoint member) {
        return null;
    }

    /**
     * Creates the failure sent to workers while the elected coordinator is still starting. Its
     * transport may retry the invocation according to the backend's normal retry budget.
     *
     * @param message diagnostic retained on the exception
     * @return the failure to throw from the coordinator operation
     */
    RuntimeException coordinatorUnavailable(String message);

    /**
     * Returns the allocator shared with other members and clients of this cluster.
     *
     * @return the allocator bound to this backend
     */
    ClusterIdGenerator idGenerator();

    /**
     * Observes which member currently owns the coordinator role.
     *
     * @return true when this member is the coordinator according to the current view
     */
    boolean isLocalCoordinator();

    /**
     * Replaces the attributes advertised by the local member to the scheduler.
     *
     * @param tags the complete replacement, including an empty map to clear the attributes
     */
    void updateLocalTags(Map<String, String> tags);

    /**
     * Listens for the departure of members eligible to host the coordinator. An application with
     * one master and worker-only nodes uses this event to end workers after master loss. Only
     * events observed during registration are delivered; registering a listener does not replay
     * earlier departures.
     *
     * @param listener receives the departed member's advertised endpoint on a backend event thread;
     *     callbacks should return promptly
     * @return a registration owned by the caller until closed or the member shuts down
     */
    ClusterRegistration onCoordinatorMemberRemoved(Consumer<String> listener);

    /**
     * Makes a running service's measurements available to the node's monitoring system.
     *
     * @param source callback invoked for each collection; it must tolerate concurrent task updates
     * @return a handle to remove the callback when its service stops
     */
    ClusterRegistration registerMetrics(Consumer<ClusterMetricCollector> source);
}
