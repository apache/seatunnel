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

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Map;
import java.util.ServiceLoader;

/** One member's current view of the engine coordinator, independent of its RPC transport. */
public interface CoordinatorElection extends AutoCloseable {
    /** Returns the elected RPC endpoint, or null while no usable election result is known. */
    MemberEndpoint coordinatorEndpoint();

    /** Returns true only while this member incarnation owns the coordinator role. */
    boolean isLocalCoordinator();

    /** Stops observing or renewing the election and releases local resources. */
    @Override
    void close();

    /**
     * Creates an election for one member incarnation. The launcher binds membership, state stores
     * and transport separately.
     */
    @Experimental
    interface Provider {
        /** Returns the stable cluster backend name accepted by the engine configuration. */
        String identifier();

        /**
         * Starts observing the cluster election and returns its member-owned handle.
         *
         * @param clusterName deployment identity shared by all members
         * @param local RPC endpoint to publish when this member holds leadership
         * @param eligible whether this member may campaign for leadership
         * @param options provider configuration for this cluster
         * @return election view to close when the member shuts down
         */
        CoordinatorElection start(
                String clusterName,
                MemberEndpoint local,
                boolean eligible,
                Map<String, String> options);
    }

    /** Selects the election by the same cluster backend identifier used by the launcher. */
    static Provider provider(String identifier) {
        Provider selected = null;
        for (Provider provider :
                ServiceLoader.load(Provider.class, Provider.class.getClassLoader())) {
            if (provider.identifier().equals(identifier)) {
                if (selected != null) {
                    throw new IllegalArgumentException(
                            "Multiple coordinator elections for " + identifier);
                }
                selected = provider;
            }
        }
        if (selected == null) {
            throw new IllegalArgumentException(
                    "No coordinator election installed for " + identifier);
        }
        return selected;
    }
}
