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

import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.cluster.ClusterBackend;
import org.apache.seatunnel.engine.common.config.cluster.ClusterConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerVoter;
import org.apache.seatunnel.engine.common.config.server.WorkerMode;

import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterConfigurationValidationTest {

    @Test
    void sharedModeStartsWithExistingControlPlane() {
        SeaTunnelConfig config = new SeaTunnelConfig();
        config.getEngineConfig().getClusterConfig().setBackend(ClusterBackend.HAZELCAST);
        assertDoesNotThrow(() -> new SeaTunnelServer(config));
    }

    @Test
    void dedicatedModeFailsBeforeTheNodeStarts() {
        SeaTunnelConfig config = new SeaTunnelConfig();
        config.getEngineConfig().getClusterConfig().setBackend(ClusterBackend.HAZELCAST);
        config.getEngineConfig().setWorkerMode(WorkerMode.DEDICATED);

        IllegalStateException failure =
                assertThrows(IllegalStateException.class, () -> new SeaTunnelServer(config));

        assertTrue(failure.getMessage().contains("worker-mode=dedicated"));
        assertTrue(failure.getMessage().contains("shared"));
    }

    @Test
    void raftBackendIsRejectedUntilTheEngineWiresTheQuorumPlane() {
        SeaTunnelConfig config = new SeaTunnelConfig();
        ClusterConfig cluster = new ClusterConfig();
        cluster.setBackend(ClusterBackend.RAFT);
        cluster.setNodeId("1");
        ControllerConfig controller = new ControllerConfig();
        controller.setVoters(
                Collections.singletonList(new ControllerVoter("1", "127.0.0.1", 5803)));
        controller.setMetadataDirectory("/tmp/seatunnel-metadata");
        cluster.setController(controller);
        config.getEngineConfig().setClusterConfig(cluster);

        IllegalStateException failure =
                assertThrows(IllegalStateException.class, () -> new SeaTunnelServer(config));

        assertTrue(failure.getMessage().contains("cluster.backend=raft"));
        assertTrue(failure.getMessage().contains("cluster.backend=hazelcast"));
    }
}
