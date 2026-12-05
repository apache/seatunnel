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

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.config.ClusterConfigurationProvider;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.MemberConfiguration;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.MemberProvider;
import org.apache.seatunnel.engine.server.RunningSeaTunnelServer;
import org.apache.seatunnel.engine.store.EngineStateStores;
import org.apache.seatunnel.engine.store.MemberStateStoreProvider;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDeployment;

import java.time.Duration;

/** A short-lived test provider that records the configuration delivered by the release launcher. */
public final class IsolatedMemberProbe implements MemberProvider, ClusterConfigurationProvider {
    public String identifier() {
        return "upgrade-probe";
    }

    public boolean supports(Role role) {
        return role == Role.CLUSTER;
    }

    public RunningSeaTunnelServer start(
            MemberConfiguration configuration, String name, ResourceManagerDeployment deployment) {
        EngineConfig engine = configuration.getEngineConfig();
        if (getClass().getClassLoader().getResource("com/hazelcast/core/HazelcastInstance.class")
                        != null
                || engine.getClusterRole() != EngineConfig.ClusterRole.WORKER
                || engine.getBackupCount() != 3
                || engine.usesNativeMemberServices()
                || !identifier().equals(engine.getClusterBackend())) {
            throw new AssertionError("Unexpected backend, worker role, YAML settings or classpath");
        }
        String rpc = engine.getRpcTransport();
        String store = engine.getStoreBackend();
        MemberRpcTransport.Provider transport = MemberRpcTransport.load(rpc);
        if ("probe-rpc".equals(rpc)
                && (!(transport instanceof ProbeTransport)
                        || !(MemberStateStoreProvider.load(store) instanceof ProbeStore))) {
            throw new AssertionError("Launcher did not select the installed probe providers");
        }
        System.out.println("Started isolated worker using " + rpc + " and " + store);
        return new RunningSeaTunnelServer(new EngineMember(configuration, deployment), () -> {});
    }

    /** An installed transport used to check selection before a listener opens. */
    public static final class ProbeTransport implements MemberRpcTransport.Provider {
        @Override
        public String identifier() {
            return "probe-rpc";
        }

        @Override
        public MemberRpcTransport bind(
                MemberEndpoint bindAddress,
                Duration timeout,
                MemberRpcTransport.Credentials credentials,
                MemberRpcTransport.Handler handler) {
            throw new UnsupportedOperationException("The launcher probe does not bind a listener");
        }
    }

    /** A storage provider recognized in distributions without the default member implementation. */
    public static final class ProbeStore implements MemberStateStoreProvider {
        @Override
        public String identifier() {
            return "probe-store";
        }

        @Override
        public <J, P, S, D> EngineStateStores<J, P, S, D> open(Context<J, P, S, D> context) {
            throw new UnsupportedOperationException("The launcher probe does not open a database");
        }
    }
}
