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

import java.util.Collections;
import java.util.List;

/**
 * Supplies cluster-specific settings after the launcher has selected a backend from engine YAML.
 */
public interface ClusterConfigurationProvider extends BackendOptions {
    /** Reads engine and provider settings for the requested role without creating a member. */
    default MemberConfiguration loadMemberConfiguration(
            byte[] yaml, EngineConfig.ClusterRole role) {
        EngineConfig engine = EngineYaml.read(yaml);
        return () -> engine;
    }
    /** Validates an optional member configuration file before the application is submitted. */
    default void validateApplicationMemberFile(String option, String path) {}

    /** JVM options needed by a member launched in a separate application container. */
    default List<String> applicationJvmOptions(String memberFile) {
        return memberFile == null
                ? Collections.emptyList()
                : Collections.singletonList("-Dseatunnel.member.config=" + memberFile);
    }

    /** Port label advertised to clients of the platform service. */
    default String servicePortName() {
        return "engine";
    }
}
