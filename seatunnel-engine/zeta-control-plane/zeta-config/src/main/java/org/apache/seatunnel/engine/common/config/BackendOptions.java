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

package org.apache.seatunnel.engine.common.config;

import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;

/**
 * Identifies an installed backend and validates its configuration before a member opens sockets or
 * storage. Implementations are discovered using the engine's class loader. Constructing a provider
 * must be side-effect free, as a distribution can include providers that are never selected.
 */
public interface BackendOptions {

    /** Services for which a distribution can install a backend. */
    enum Role { CLUSTER, STORE }

    /** Returns the stable name accepted in the engine configuration. */
    String identifier();

    /** Returns whether this provider implements the requested service. */
    boolean supports(Role role);

    /** Returns whether an omitted name selects this provider for the given service. */
    default boolean isDefault(Role role) {
        return false;
    }

    /** Checks options for a selected provider. Implementations throw before allocating resources. */
    default void validate(EngineConfig configuration, Role role) {}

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
        for (BackendOptions options : ServiceLoader.load(BackendOptions.class, BackendOptions.class.getClassLoader())) {
            if (!options.supports(role)) {
                continue;
            }
            available.add(options.identifier());
            if (name == null ? options.isDefault(role) : options.identifier().equals(name)) {
                if (selected != null) {
                    throw new IllegalArgumentException("Multiple backends match " + role + " configuration: " + name);
                }
                selected = options;
            }
        }
        if (selected == null) {
            throw new IllegalArgumentException("No " + role + " backend matches " + name + ". Installed backends: " + available);
        }
        return selected;
    }
}
