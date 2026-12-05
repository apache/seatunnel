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

import org.apache.seatunnel.engine.config.BackendOptions;
import org.apache.seatunnel.engine.config.MemberConfiguration;

import java.util.Collections;
import java.util.List;

/**
 * Loads member settings for a backend that supports starting complete engine members. The launcher
 * discovers it as a {@link BackendOptions} provider for the cluster role. Application submission
 * also uses it to prepare the selected backend's files and process arguments.
 */
public interface ClusterConfigurationProvider extends BackendOptions {
    /**
     * Reads one launch's configuration before the launcher applies its role and starts the member.
     * Providers can use the role to select a backend-specific discovery file.
     *
     * @param yaml contents of the selected engine YAML
     * @param role requested member role, or null when the caller has no role-specific override
     * @return mutable configuration owned by this launch
     */
    default MemberConfiguration loadMemberConfiguration(
            byte[] yaml, EngineConfig.ClusterRole role) {
        EngineConfig engine = EngineYaml.read(yaml);
        return () -> engine;
    }
    /**
     * Checks a user-supplied provider file during application submission. The caller has already
     * established that the option is present.
     *
     * @param option deployment option name for diagnostics
     * @param path provider file path resolved for the application member
     * @throws IllegalArgumentException if the provider rejects the file
     */
    default void validateApplicationMemberFile(String option, String path) {}

    /**
     * Returns JVM arguments to pass to the application member, one list element per argument.
     *
     * @param memberFile provider file path inside the member container, or null if omitted
     */
    default List<String> applicationJvmOptions(String memberFile) {
        return memberFile == null
                ? Collections.emptyList()
                : Collections.singletonList("-Dseatunnel.member.config=" + memberFile);
    }

    /** Returns the port name published by the application's service for member connections. */
    default String servicePortName() {
        return "engine";
    }
}
