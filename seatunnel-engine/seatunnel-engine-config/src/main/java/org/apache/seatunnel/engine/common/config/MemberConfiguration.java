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

/** Supplies the engine settings used to launch a member with its selected cluster provider. */
public interface MemberConfiguration {
    /** Returns the settings validated before the launcher creates the member. */
    EngineConfig getEngineConfig();

    /** Applies worker-only membership semantics before startup. */
    default void configureWorkerRole() {
        getEngineConfig().setClusterRole(EngineConfig.ClusterRole.WORKER);
    }

    /**
     * Configures discovery for a member launched locally under the given cluster name.
     *
     * @throws UnsupportedOperationException if the backend does not support local deployment
     */
    default void configureLocalMember(String clusterName) {
        throw new UnsupportedOperationException(
                "The cluster backend does not support local deployment");
    }

    /**
     * Configures the application cluster name and the master address used for member discovery.
     *
     * @throws UnsupportedOperationException if the backend does not support application membership
     */
    default void configureApplicationMembership(String clusterName, String masterAddress) {
        throw new UnsupportedOperationException(
                "The cluster backend does not support application membership");
    }

    /**
     * Sets the master's listening port and the address it advertises to application workers.
     *
     * @throws UnsupportedOperationException if application master endpoints are unsupported
     */
    default void setApplicationMasterEndpoint(int port, String publicAddress) {
        throw new UnsupportedOperationException(
                "The cluster backend does not support application master endpoints");
    }

    /**
     * Applies process settings needed to start an application worker. Invoke this before member
     * startup.
     *
     * @throws UnsupportedOperationException if the backend cannot launch application workers
     */
    default void configureApplicationWorkerProcess() {
        throw new UnsupportedOperationException(
                "The cluster backend does not support application workers");
    }
}
