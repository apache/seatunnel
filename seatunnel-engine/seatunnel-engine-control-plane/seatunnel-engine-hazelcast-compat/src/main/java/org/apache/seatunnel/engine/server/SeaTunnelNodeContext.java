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

import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastJoiners;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;

import com.hazelcast.instance.impl.DefaultNodeContext;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.internal.cluster.Joiner;
import lombok.NonNull;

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
        this.seaTunnelConfig = seaTunnelConfig;
        this.resourceManagerFactory = resourceManagerFactory;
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
        return HazelcastJoiners.create(node, seaTunnelConfig.getHazelcastConfig());
    }
}
