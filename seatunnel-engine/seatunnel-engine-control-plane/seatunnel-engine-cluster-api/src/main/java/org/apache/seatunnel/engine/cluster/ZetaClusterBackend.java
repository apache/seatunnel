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
 * Membership, election and registration services attached to one running engine member.
 *
 * <p>The election identifies a member by its cluster address. A separate RPC transport resolves its
 * listener from that member's published metadata when sending a command.
 *
 * <pre>
 * coordinatorEndpoint()             rpcEndpoint(member)
 *         |                                 |
 *         v                                 v
 * elected member's cluster address ----&gt; member's RPC listener
 * </pre>
 *
 * <p>On shutdown the engine closes its RPC transport before it closes this handle. A backend
 * releases resources it acquired for this member. The launcher closes any node it lent to the
 * backend.
 */
public interface ZetaClusterBackend extends ClusterMembership, CoordinatorElection {
    /**
     * Publishes a separate transport's bound listener for this member incarnation. The engine calls
     * this during member startup, after binding the listener. {@link #rpcEndpoint(MemberEndpoint)}
     * must resolve the published address only while the corresponding member is present.
     *
     * @param port the port on the advertised member host where the RPC listener is already bound
     * @param certificateFingerprint lowercase hexadecimal SHA-256 digest of this member's TLS leaf
     *     certificate, or null when the transport authenticates member addresses directly
     * @throws UnsupportedOperationException if the backend cannot publish a separate listener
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
     * Resolves the TLS identity used to authorize commands from this member. The same host and port
     * may be reused by a later incarnation.
     *
     * @param member cluster endpoint of the member being authorized
     * @return its unique published leaf fingerprint, or null for address-authenticated transports
     * @throws IllegalStateException if a certificate-authenticated member has left or its
     *     fingerprint cannot be uniquely associated with that member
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

    /** Returns the allocator shared by the members and clients of this cluster. */
    ClusterIdGenerator idGenerator();

    /**
     * Replaces the attributes advertised by the local member to the scheduler.
     *
     * @param tags the complete replacement, including an empty map to clear the attributes
     */
    void updateLocalTags(Map<String, String> tags);

    /**
     * Listens for the departure of members eligible to host the coordinator. An application with
     * one master and worker-only nodes uses this event to end workers after master loss. The
     * registration delivers subsequent departures, including departures of eligible members that
     * did not hold leadership.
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
