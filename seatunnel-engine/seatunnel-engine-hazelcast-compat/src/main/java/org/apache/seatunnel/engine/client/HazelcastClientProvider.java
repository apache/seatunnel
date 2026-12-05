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

package org.apache.seatunnel.engine.client;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastClusterBackend;
import org.apache.seatunnel.engine.common.config.ConfigProvider;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Member;

import java.util.Collections;
import java.util.Set;

/** The released SDK and its configuration, selected only for Hazelcast deployments. */
public final class HazelcastClientProvider implements EngineClientProvider.ReleasedMembership {
    @Override
    public String identifier() {
        return HazelcastClusterBackend.IDENTIFIER;
    }

    @Override
    public SeaTunnelClient connect(
            String clusterName, MemberEndpoint endpoint, Long timeoutMillis) {
        ClientConfig config = ConfigProvider.locateAndGetClientConfig();
        if (clusterName != null && !clusterName.isEmpty()) {
            config.setClusterName(clusterName);
        }
        if (endpoint != null) {
            config.getNetworkConfig().setAddresses(Collections.singletonList(endpoint.toString()));
        }
        if (timeoutMillis != null) {
            config.getConnectionStrategyConfig()
                    .getConnectionRetryConfig()
                    .setClusterConnectTimeoutMillis(timeoutMillis);
        }
        return new SeaTunnelClient(config);
    }

    @Override
    public Set<Member> showClusterMembers(String name) {
        return ClusterMembersCommandSupport.showClusterMembers(name);
    }
}
