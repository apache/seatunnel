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

package org.apache.seatunnel.engine.client;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.config.BackendOptions;

import java.util.ServiceLoader;
import java.util.Set;

/** Opens caller-owned client connections for the selected cluster. */
public interface EngineClientProvider {
    /** Returns the client transport identifier used for provider selection. */
    String identifier();

    /**
     * Opens a client to the named cluster. The caller owns the returned client.
     *
     * @param endpoint explicit member endpoint, or null to use configured discovery
     * @param timeoutMillis connection timeout in milliseconds, or null to use the provider default
     */
    EngineClient connect(String clusterName, MemberEndpoint endpoint, Long timeoutMillis);

    /** Prints the cluster membership report and closes the diagnostic connection. */
    void printClusterMembers(String clusterName);

    /** Binary compatibility for applications invoking the 3.1 CLI command as a Java API. */
    interface ReleasedMembership extends EngineClientProvider {
        /**
         * Displays the released CLI membership report and returns the members represented in it.
         */
        Set<?> showClusterMembers(String clusterName);

        /** {@inheritDoc} */
        @Override
        default void printClusterMembers(String clusterName) {
            showClusterMembers(clusterName);
        }
    }

    /**
     * Resolves a provider by backend identifier, falling back to its configured member transport.
     *
     * @throws IllegalArgumentException if no unique provider can be selected
     */
    static EngineClientProvider select(String backend) {
        EngineClientProvider direct = find(backend);
        if (direct != null) {
            return direct;
        }
        String transport =
                BackendOptions.resolve(BackendOptions.Role.CLUSTER, backend).memberTransport();
        EngineClientProvider selected = find(transport);
        if (selected == null) {
            throw new IllegalArgumentException("No client provider installed for " + backend);
        }
        return selected;
    }

    /**
     * Returns the single installed provider for the transport, or null when none is registered.
     * Duplicate registrations fail selection.
     */
    private static EngineClientProvider find(String transport) {
        EngineClientProvider selected = null;
        for (EngineClientProvider provider :
                ServiceLoader.load(
                        EngineClientProvider.class, EngineClientProvider.class.getClassLoader())) {
            if (provider.identifier().equals(transport)) {
                if (selected != null) {
                    throw new IllegalArgumentException(
                            "Multiple client providers registered for " + transport);
                }
                selected = provider;
            }
        }
        return selected;
    }
}
