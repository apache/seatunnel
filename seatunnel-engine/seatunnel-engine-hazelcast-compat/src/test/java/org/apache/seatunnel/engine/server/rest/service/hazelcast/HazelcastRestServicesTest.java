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

package org.apache.seatunnel.engine.server.rest.service.hazelcast;

import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.server.MemberServices;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.rest.service.RestServices;
import org.apache.seatunnel.engine.server.rpc.MemberObservabilityGateway;

import org.junit.jupiter.api.Test;

import com.hazelcast.instance.impl.Node;
import com.hazelcast.instance.impl.NodeExtension;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

class HazelcastRestServicesTest {
    private final SeaTunnelServer server = mock(SeaTunnelServer.class);
    private final NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);

    private void selectSeparateCarrier() {
        SeaTunnelConfig config = mock(SeaTunnelConfig.class);
        EngineConfig engine = mock(EngineConfig.class);
        when(engine.usesNativeMemberServices()).thenReturn(false);
        when(server.getSeaTunnelConfig()).thenReturn(config);
        when(config.getEngineConfig()).thenReturn(engine);
    }

    @Test
    void rejectsLegacyFactoriesBeforeSelectedCarrierStarts() {
        selectSeparateCarrier();
        assertThrows(
                IllegalStateException.class,
                () -> HazelcastRestServices.create(nodeEngine, server));
        assertThrows(
                IllegalStateException.class,
                () -> HazelcastRestServices.jobGateway(nodeEngine, server));
    }

    @Test
    void keepsSelectedCarrierDuringElectionWithNoCoordinator() {
        selectSeparateCarrier();
        Node node = mock(Node.class);
        NodeExtension extension =
                mock(NodeExtension.class, withSettings().extraInterfaces(MemberServices.class));
        when(nodeEngine.getNode()).thenReturn(node);
        when(node.getNodeExtension()).thenReturn(extension);
        when(server.getClusterBackend()).thenReturn(mock(ZetaClusterBackend.class));
        MemberObservabilityGateway selected = mock(MemberObservabilityGateway.class);
        RestServices services =
                HazelcastRestServices.create(nodeEngine, server, selected, peer -> false);
        Map<String, String> tags = Map.of("rack", "east");
        services.getPendingJobs().getPendingJobs(tags, null, 10);
        verify(selected).getPendingJobs(tags, null, 10);
    }
}
