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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;
import org.apache.seatunnel.engine.common.config.ClusterConfigurationProvider;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.IndependentMemberStateStores;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.store.MemberStateStoreProvider;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Resolves independent services on the runtime classpath without loading a Hazelcast adapter. */
public class MemberRpcSelectionTest {
    private static final String CLUSTER = "test-cluster";
    private static final String CARRIER = "test-member-transport";
    private static final String STORE = "test-state-store";

    @Test
    void independentlyInstalledProvidersCanReplaceBothDefaults() {
        String yaml =
                String.join(
                        "\n",
                        "seatunnel:",
                        "  engine:",
                        "    cluster:",
                        "      backend: " + CLUSTER,
                        "    rpc:",
                        "      transport: " + CARRIER,
                        "      options:",
                        "        identity: service-account",
                        "    store:",
                        "      backend: " + STORE,
                        "      options:",
                        "        database: testing");
        EngineConfig config =
                new TestCluster()
                        .loadMemberConfiguration(
                                yaml.getBytes(StandardCharsets.UTF_8),
                                EngineConfig.ClusterRole.WORKER)
                        .getEngineConfig();
        config.validateBackends();
        EngineMember member = mock(EngineMember.class);
        ZetaClusterBackend membership = mock(ZetaClusterBackend.class);
        when(member.getClusterBackend()).thenReturn(membership);
        when(membership.localEndpoint()).thenReturn(new MemberEndpoint("localhost", 5801));
        try (MemberRpcServices services = MemberRpcServices.open(member, config);
                EngineStateStores states =
                        IndependentMemberStateStores.open(
                                config, membership, services.commands().workerErrorCounters())) {
            assertEquals(STORE, states.backendIdentifier());
            verify(membership).advertiseRpcListener(6103);
            verify(member, never()).getMemberBindings();
        }
        assertThrows(
                IllegalArgumentException.class,
                () -> MemberStateStoreProvider.load("uninstalled-store"));
        assertThrows(
                IllegalArgumentException.class,
                () -> MemberRpcTransport.load("uninstalled-transport"));
    }

    @Test
    void clusterDefaultsApplyOnlyWhenAServiceWasOmitted() {
        EngineConfig config = new EngineConfig();
        config.setClusterBackend(CLUSTER);
        IllegalArgumentException missing =
                assertThrows(IllegalArgumentException.class, config::validateBackends);
        assertEquals(
                "Cluster backend " + CLUSTER + " requires an explicit rpc.transport",
                missing.getMessage());

        config.setRpcTransport(CARRIER);
        config.validateBackends();
        assertEquals(STORE, config.getStoreBackend());
        config.setStoreBackend("alternate-store");
        config.validateBackends();
        assertEquals("alternate-store", config.getStoreBackend());
    }

    public static final class TestCluster implements ClusterConfigurationProvider {
        @Override
        public String identifier() {
            return CLUSTER;
        }

        @Override
        public String defaultStoreBackend() {
            return STORE;
        }

        @Override
        public boolean supports(Role role) {
            return role == Role.CLUSTER;
        }
    }

    public static final class TestTransport implements MemberRpcTransport.Provider {
        @Override
        public String identifier() {
            return CARRIER;
        }

        @Override
        public MemberRpcTransport bind(
                MemberEndpoint bindAddress,
                Duration timeout,
                Map<String, String> options,
                MemberRpcTransport.Handler handler) {
            assertEquals(Map.of("identity", "service-account"), options);
            MemberRpcTransport transport = mock(MemberRpcTransport.class);
            when(transport.localPort()).thenReturn(6103);
            return transport;
        }
    }

    public static final class TestStore implements MemberStateStoreProvider {
        @Override
        public String identifier() {
            return STORE;
        }

        @Override
        public <J, P, S, D> org.apache.seatunnel.engine.store.EngineStateStores<J, P, S, D> open(
                Context<J, P, S, D> context) {
            assertEquals(new MemberEndpoint("localhost", 5801), context.getMember());
            assertEquals("testing", context.getOptions().get("database"));
            @SuppressWarnings("unchecked")
            org.apache.seatunnel.engine.store.EngineStateStores<J, P, S, D> states =
                    mock(org.apache.seatunnel.engine.store.EngineStateStores.class);
            when(states.metricsSnapshotStore()).thenReturn(mock(MetricsSnapshotStateStore.class));
            when(states.backendIdentifier()).thenReturn(STORE);
            return states;
        }
    }

    @Test
    void missingTransportProviderStopsStartupBeforeAnyNativeGatewayIsOpened() {
        EngineConfig config = new EngineConfig();
        config.setClusterBackend(CLUSTER);
        config.setRpcTransport("uninstalled-transport");
        EngineMember member = mock(EngineMember.class);
        ZetaClusterBackend cluster = mock(ZetaClusterBackend.class);
        when(member.getClusterBackend()).thenReturn(cluster);
        when(cluster.localEndpoint()).thenReturn(new MemberEndpoint("localhost", 5801));
        IllegalArgumentException failure =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> MemberRpcServices.open(member, config));
        assertEquals(
                "No installed member RPC transport: uninstalled-transport", failure.getMessage());
        verify(member, never()).getMemberBindings();
    }
}
