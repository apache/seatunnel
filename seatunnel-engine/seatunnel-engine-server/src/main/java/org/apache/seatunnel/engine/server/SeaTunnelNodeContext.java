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

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.env.EnvironmentUtil;
import org.apache.seatunnel.engine.server.joiner.LiteNodeDropOutDiscoveryJoiner;
import org.apache.seatunnel.engine.server.joiner.LiteNodeDropOutMulticastJoiner;
import org.apache.seatunnel.engine.server.joiner.LiteNodeDropOutTcpIpJoiner;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;

import com.hazelcast.config.JoinConfig;
import com.hazelcast.config.MemberAttributeConfig;
import com.hazelcast.instance.impl.DefaultNodeContext;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.internal.cluster.Joiner;
import com.hazelcast.internal.config.AliasedDiscoveryConfigUtils;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import static com.hazelcast.config.ConfigAccessor.getActiveMemberNetworkConfig;
import static com.hazelcast.spi.properties.ClusterProperty.DISCOVERY_SPI_ENABLED;

@Slf4j
public class SeaTunnelNodeContext extends DefaultNodeContext {

    private final SeaTunnelConfig seaTunnelConfig;
    private final ResourceManagerFactory resourceManagerFactory;

    /**
     * Creates a node context preserving the existing jar-path behavior.
     *
     * @param seaTunnelConfig node configuration retained for node initialization
     */
    public SeaTunnelNodeContext(@NonNull SeaTunnelConfig seaTunnelConfig) {
        this(seaTunnelConfig, new ResourceManagerFactory());
    }

    public SeaTunnelNodeContext(
            @NonNull SeaTunnelConfig seaTunnelConfig,
            @NonNull ResourceManagerFactory resourceManagerFactory) {
        this(
                seaTunnelConfig,
                resourceManagerFactory,
                EnvironmentUtil.getVersion().getProjectVersion());
    }

    /**
     * Creates a node context whose member reports the given SeaTunnel version to the cluster. The
     * version is a member attribute, so it has to be in the Hazelcast config before the node is
     * created.
     *
     * @param memberVersion version to report, or null to report none
     */
    @VisibleForTesting
    SeaTunnelNodeContext(
            @NonNull SeaTunnelConfig seaTunnelConfig,
            @NonNull ResourceManagerFactory resourceManagerFactory,
            String memberVersion) {
        this.seaTunnelConfig = seaTunnelConfig;
        this.resourceManagerFactory = resourceManagerFactory;
        MemberAttributeConfig memberAttributeConfig =
                seaTunnelConfig.getHazelcastConfig().getMemberAttributeConfig();
        if (memberVersion == null) {
            memberAttributeConfig.removeAttribute(MemberVersionCheck.VERSION_ATTRIBUTE);
        } else {
            memberAttributeConfig.setAttribute(MemberVersionCheck.VERSION_ATTRIBUTE, memberVersion);
        }
    }

    /**
     * Creates this node's Engine extension with the dependencies captured by the context.
     *
     * @param node Hazelcast node owning the extension and Engine server lifecycle
     * @return a fresh SeaTunnel extension with the node-local jar resolver
     */
    @Override
    public NodeExtension createNodeExtension(@NonNull Node node) {
        return new NodeExtension(node, seaTunnelConfig, resourceManagerFactory);
    }

    @Override
    public Joiner createJoiner(Node node) {

        JoinConfig join =
                getActiveMemberNetworkConfig(seaTunnelConfig.getHazelcastConfig()).getJoin();
        join.verify();

        // update for seatunnel, lite member can not become master node
        if (join.getMulticastConfig().isEnabled() && node.multicastService != null) {
            log.info("Using LiteNodeDropOutMulticast Multicast discovery");
            return new LiteNodeDropOutMulticastJoiner(node);
        } else if (join.getTcpIpConfig().isEnabled()) {
            log.info("Using LiteNodeDropOutTcpIpJoiner TCP/IP discovery");
            return new LiteNodeDropOutTcpIpJoiner(node);
        } else if (node.getProperties().getBoolean(DISCOVERY_SPI_ENABLED)
                || isAnyAliasedConfigEnabled(join)
                || join.isAutoDetectionEnabled()) {
            log.info("Using LiteNodeDropOutDiscoveryJoiner Discovery SPI");
            return new LiteNodeDropOutDiscoveryJoiner(node);
        }
        return null;
    }

    private boolean isAnyAliasedConfigEnabled(JoinConfig join) {
        return !AliasedDiscoveryConfigUtils.createDiscoveryStrategyConfigs(join).isEmpty();
    }
}
