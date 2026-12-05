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

/**
 * The coordinator observed by one member. The runtime may read this view concurrently with an
 * election update. Each call observes leadership at that instant, so callers must tolerate losing
 * the coordinator between a lookup and issuing a command.
 */
public interface CoordinatorElection extends AutoCloseable {
    /**
     * Returns the elected member's advertised cluster endpoint, or null while the result is
     * unknown. A separate RPC transport resolves its listener using that endpoint.
     */
    MemberEndpoint coordinatorEndpoint();

    /**
     * Returns whether this member incarnation holds leadership in the current view. An observer
     * that is ineligible to campaign always returns false.
     */
    boolean isLocalCoordinator();

    /**
     * Releases resources owned by this election handle. Another member may need to wait for a
     * session or lease to expire before it can acquire leadership.
     */
    @Override
    void close();

    /**
     * Starts an election for one member incarnation. Election providers are discovered by {@link
     * ServiceLoader}. The launcher supplies membership, state storage and transport separately.
     */
    @Experimental
    interface Provider {
        /** Returns the stable cluster backend name accepted by the engine configuration. */
        String identifier();

        /**
         * Starts observing the election. Returning a handle does not require a leader to have been
         * elected yet. Eligible members can acquire leadership and must give it up when the
         * election can no longer confirm that their incarnation owns it.
         *
         * @param clusterName deployment identity shared by the participants in this election
         * @param local advertised cluster endpoint to publish when this member holds leadership
         * @param eligible whether this member may campaign or must only observe
         * @param options this member's settings for locating and accessing the shared election
         * @return election handle the caller closes when the member shuts down
         */
        CoordinatorElection start(
                String clusterName,
                MemberEndpoint local,
                boolean eligible,
                Map<String, String> options);
    }

    /**
     * Finds the installed election provider for the configured cluster backend.
     *
     * @throws IllegalArgumentException if no provider or multiple providers claim the identifier
     */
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
