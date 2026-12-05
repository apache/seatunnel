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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.MemberConfiguration;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDeployment;

import java.util.ServiceLoader;

/** Selects the cluster provider for a standalone or application deployment. */
public final class ZetaMemberLauncher {
    private ZetaMemberLauncher() {}

    /**
     * Resolves the configured backends and starts the selected cluster member once.
     *
     * @param configuration settings for the member and the cluster it joins
     * @param instanceName optional local instance name, or null for the provider default
     * @param resourceManagerFactory resource manager supplied by the deployment
     * @return a handle that the caller closes to stop the member
     * @throws IllegalArgumentException if the selected provider is unavailable or ambiguous
     */
    public static RunningSeaTunnelServer start(
            MemberConfiguration configuration,
            String instanceName,
            ResourceManagerDeployment resourceManagerFactory) {
        EngineConfig engine = configuration.getEngineConfig();
        engine.validateBackends();
        String selected = engine.getClusterBackend();
        MemberProvider provider = null;
        for (MemberProvider candidate :
                ServiceLoader.load(MemberProvider.class, MemberProvider.class.getClassLoader())) {
            if (candidate.identifier().equals(selected)) {
                if (provider != null) {
                    throw new IllegalArgumentException(
                            "Multiple member providers registered for " + selected);
                }
                provider = candidate;
            }
        }
        if (provider == null) {
            throw new IllegalArgumentException(
                    "No complete member backend installed for " + selected);
        }
        return provider.start(configuration, instanceName, resourceManagerFactory);
    }
}
