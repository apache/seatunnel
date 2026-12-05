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

package org.apache.seatunnel.engine.config.hazelcast;

import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastClusterBackend;
import org.apache.seatunnel.engine.common.config.ClusterConfigurationProvider;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.YamlSeaTunnelConfigBuilder;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/** The built-in cluster and distributed store used by 3.1 deployments. */
public final class HazelcastBackendOptions implements ClusterConfigurationProvider {
    @Override
    public String identifier() {
        return HazelcastClusterBackend.IDENTIFIER;
    }

    @Override
    public boolean usesNativeMemberServices() {
        return true;
    }

    @Override
    public boolean supports(Role role) {
        return role == Role.CLUSTER || role == Role.STORE;
    }

    @Override
    public boolean isDefault(Role role) {
        return supports(role);
    }

    @Override
    public SeaTunnelConfig loadMemberConfiguration(byte[] yaml, EngineConfig.ClusterRole role) {
        if (System.getProperty("log4j2.configurationFile") != null
                && System.getProperty("hazelcast.logging.type") == null) {
            System.setProperty("hazelcast.logging.type", "log4j2");
        }
        YamlSeaTunnelConfigBuilder builder =
                new YamlSeaTunnelConfigBuilder(new ByteArrayInputStream(yaml))
                        .setProperties(System.getProperties());
        String directory = System.getProperty("seatunnel.config.dir");
        if (directory == null || System.getProperty("hazelcast.config") != null) {
            return builder.build();
        }
        String override = System.getenv("HAZELCAST_CONFIG");
        String name =
                role == null || role == EngineConfig.ClusterRole.MASTER_AND_WORKER
                        ? "hazelcast.yaml"
                        : "hazelcast-" + role.name().toLowerCase(Locale.ROOT) + ".yaml";
        File file =
                override == null || override.isEmpty()
                        ? new File(directory, name)
                        : new File(override);
        return builder.build(new SeaTunnelConfig(), () -> ConfigProvider.loadMemberConfig(file));
    }

    @Override
    public void validateApplicationMemberFile(String option, String path) {
        String name = path.toLowerCase(Locale.ROOT);
        if (!name.endsWith(".yaml") && !name.endsWith(".yml") && !name.endsWith(".xml")) {
            throw new IllegalArgumentException(
                    option + " must reference a .yaml, .yml or .xml file");
        }
    }

    @Override
    public List<String> applicationJvmOptions(String memberFile) {
        String logger = "-Dhazelcast.logging.type=log4j2";
        return memberFile == null
                ? Collections.singletonList(logger)
                : Arrays.asList(logger, "-Dhazelcast.config=" + memberFile);
    }

    @Override
    public String servicePortName() {
        return HazelcastClusterBackend.IDENTIFIER;
    }
}
