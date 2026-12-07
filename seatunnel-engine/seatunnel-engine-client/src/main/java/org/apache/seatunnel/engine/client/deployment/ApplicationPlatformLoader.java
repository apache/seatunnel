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

package org.apache.seatunnel.engine.client.deployment;

import org.apache.seatunnel.engine.common.runtime.DeployType;

import java.util.ServiceLoader;

/** Resolves one unambiguous platform provider from the application class path. */
public final class ApplicationPlatformLoader {

    /**
     * Discovers the provider using the current thread's context class loader. Providers registered
     * under the 3.1 SPI are consulted only if no native factory handles the requested type.
     *
     * @param type requested external platform
     * @return the selected platform factory without opening platform connections
     * @throws IllegalStateException if the selected SPI has multiple providers for the platform
     * @throws IllegalArgumentException if neither SPI has a provider for the platform
     */
    @SuppressWarnings("unchecked")
    public <ID> ApplicationPlatformFactory<ID> getClusterClientFactory(DeployType type) {
        ApplicationPlatformFactory<?> deployerFactory =
                find(type, ServiceLoader.load(ApplicationPlatformFactory.class));
        if (deployerFactory == null) {
            for (Compatibility legacy : ServiceLoader.load(Compatibility.class)) {
                ApplicationPlatformFactory<?> candidate = legacy.find(type);
                if (candidate != null) {
                    if (deployerFactory != null) {
                        throw new IllegalStateException(
                                "Multiple application deployment providers for " + type);
                    }
                    deployerFactory = candidate;
                }
            }
        }
        if (deployerFactory == null) {
            throw new IllegalArgumentException(
                    "No application deployment provider for "
                            + type
                            + "; install its jars under resource-managers/ in the SeaTunnel distribution");
        }
        // The selected platform determines the native ID type; keep the SPI cast at this boundary.
        return (ApplicationPlatformFactory<ID>) deployerFactory;
    }

    /** Optional adapters expose existing deployment provider registrations to the engine. */
    public interface Compatibility {
        /**
         * Returns the legacy application factory for this deployment type, or null when the
         * provider does not support it.
         */
        ApplicationPlatformFactory<?> find(DeployType type);
    }

    /** Selects one platform without constructing a descriptor or opening a connection. */
    public static <F extends ApplicationPlatformFactory> F find(
            DeployType type, Iterable<F> providers) {
        F selected = null;
        for (F provider : providers) {
            if (provider.getDeployType() == type) {
                if (selected != null) {
                    throw new IllegalStateException(
                            "Multiple application deployment providers for " + type);
                }
                selected = provider;
            }
        }
        return selected;
    }
}
