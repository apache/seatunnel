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

import org.apache.seatunnel.engine.common.config.MemberConfiguration;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDeployment;

/**
 * Starts an engine member for one installed cluster backend. The launcher discovers providers using
 * the engine class loader and selects one by its configured name before allocating a member.
 * Providers must have a public, side-effect-free no-argument constructor.
 */
public interface MemberProvider {

    /** Returns the name accepted in {@code seatunnel.engine.cluster.backend}. */
    String identifier();

    /**
     * Starts one member with its configured role. If startup fails, the provider releases any
     * resources it acquired before propagating the failure.
     *
     * @param configuration validated engine and cluster configuration
     * @param instanceName optional local instance name, or null for the configured default
     * @param resourceManagerFactory resource manager supplied by this deployment
     * @return a running member owned by the caller until it closes the handle
     */
    RunningSeaTunnelServer start(
            MemberConfiguration configuration,
            String instanceName,
            ResourceManagerDeployment resourceManagerFactory);
}
