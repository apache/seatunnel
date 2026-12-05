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

package org.apache.seatunnel.engine.config;

import org.apache.seatunnel.engine.common.config.EngineConfig;

import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;

/**
 * Identifies an installed backend and validates its configuration before a member opens sockets or
 * storage. Implementations are discovered using this interface's class loader. Constructing a
 * descriptor must be side-effect free. Discovery also instantiates descriptors for backends that
 * the deployment will never open.
 */
public interface BackendOptions {

    /** Services for which a distribution can install a backend. */
    enum Role {
        /** Membership and coordination of participating engine members. */
        CLUSTER,
        /** Storage of engine data within the scope supported by the selected provider. */
        STORE
    }

    /** @return the stable name accepted in the engine configuration */
    String identifier();

    /**
     * @param role service requested by the deployment
     * @return true when this provider can validate options for this service
     */
    boolean supports(Role role);

    /**
     * Whether this cluster uses its own in-band RPC and state store. Those services are reserved
     * for members of this backend. Other clusters resolve each service independently.
     */
    default boolean usesNativeMemberServices() {
        return false;
    }

    /**
     * Returns the transport identifier to use when {@code rpc.transport} is omitted. A cluster that
     * supplies its own channel uses its cluster identifier. An independent cluster can name an
     * installed transport or return {@code null} to require an explicit selection.
     */
    default String defaultRpcTransport() {
        return usesNativeMemberServices() ? identifier() : null;
    }

    /**
     * Returns the control-state store identifier to use when {@code store.backend} is omitted. A
     * cluster that supplies its own store uses its cluster identifier. An independent cluster can
     * name an installed store or return {@code null} to require an explicit selection.
     */
    default String defaultStoreBackend() {
        return usesNativeMemberServices() ? identifier() : null;
    }

    /**
     * Returns whether the service identifier belongs exclusively to an installed member platform.
     */
    static boolean isNativeService(String identifier) {
        for (BackendOptions provider :
                ServiceLoader.load(BackendOptions.class, BackendOptions.class.getClassLoader())) {
            if (provider.supports(Role.CLUSTER)
                    && provider.usesNativeMemberServices()
                    && provider.identifier().equals(identifier)) {
                return true;
            }
        }
        return false;
    }

    /**
     * @param role service with an omitted backend name
     * @return true if this provider is the distribution default for that service
     */
    default boolean isDefault(Role role) {
        return false;
    }

    /**
     * Validates the selected options without opening a member or store.
     *
     * @param configuration deployment configuration to validate
     * @param role the selected service
     * @throws IllegalArgumentException if the service's required options are invalid
     */
    default void validate(EngineConfig configuration, Role role) {
        if (role == Role.CLUSTER && !configuration.getClusterBackendOptions().isEmpty()) {
            throw new IllegalArgumentException(
                    "Unsupported cluster options for "
                            + identifier()
                            + ": "
                            + configuration.getClusterBackendOptions().keySet());
        }
    }

    /**
     * Resolves the configured name for one service. When a name is omitted, exactly one installed
     * provider must declare itself the default for that service.
     *
     * @param role service selected by the deployment
     * @param name configured name, or null to select the distribution default
     * @return the matching installed provider
     * @throws IllegalArgumentException if the selection is missing or ambiguous
     */
    static BackendOptions resolve(Role role, String name) {
        BackendOptions selected = null;
        List<String> available = new ArrayList<>();
        for (BackendOptions options :
                ServiceLoader.load(BackendOptions.class, BackendOptions.class.getClassLoader())) {
            if (!options.supports(role)) {
                continue;
            }
            available.add(options.identifier());
            if (name == null ? options.isDefault(role) : options.identifier().equals(name)) {
                if (selected != null) {
                    throw new IllegalArgumentException(
                            "Multiple backends match " + role + " configuration: " + name);
                }
                selected = options;
            }
        }
        if (selected == null) {
            throw new IllegalArgumentException(
                    "No "
                            + role
                            + " backend matches "
                            + name
                            + ". Installed backends: "
                            + available);
        }
        return selected;
    }
}
