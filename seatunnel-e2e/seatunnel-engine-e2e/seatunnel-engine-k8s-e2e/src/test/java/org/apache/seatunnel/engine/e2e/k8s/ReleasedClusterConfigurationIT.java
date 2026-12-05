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

package org.apache.seatunnel.engine.e2e.k8s;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.EngineYaml;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.server.RunningSeaTunnelServer;
import org.apache.seatunnel.engine.server.ZetaMemberLauncher;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDeployment;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.config.YamlClientConfigBuilder;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/** Runs the published 3.1.0 cluster YAML files byte-for-byte without a backend selector. */
class ReleasedClusterConfigurationIT {
    @TempDir Path directory;

    @ParameterizedTest(name = "released configuration, separated master and worker = {0}")
    @ValueSource(booleans = {false, true})
    void releasedConfigurationStartsHazelcastAndAcceptsReleasedClient(boolean separated)
            throws Exception {
        Path configDir =
                Path.of(getClass().getResource("/compatibility/3.1.0/seatunnel.yaml").toURI())
                        .getParent();
        String oldConfig = System.getProperty("seatunnel.config");
        String oldDirectory = System.getProperty("seatunnel.config.dir");
        DeployMode previousMode = Common.getDeployMode();
        try {
            System.setProperty("seatunnel.config", configDir.resolve("seatunnel.yaml").toString());
            System.setProperty("seatunnel.config.dir", configDir.toString());
            Common.setDeployMode(DeployMode.CLUSTER);
            EngineConfig.ClusterRole role =
                    separated
                            ? EngineConfig.ClusterRole.MASTER
                            : EngineConfig.ClusterRole.MASTER_AND_WORKER;
            SeaTunnelConfig config = releasedMember(role);
            assertEquals("hazelcast", config.getEngineConfig().getClusterBackend());
            assertEquals("hazelcast", config.getEngineConfig().getStoreBackend());
            ClientConfig clientConfig;
            try (InputStream yaml =
                    Files.newInputStream(configDir.resolve("hazelcast-client.yaml"))) {
                clientConfig = new YamlClientConfigBuilder(yaml).build();
            }
            try (RunningSeaTunnelServer node =
                            ZetaMemberLauncher.start(
                                    config, null, new ResourceManagerDeployment());
                    RunningSeaTunnelServer worker =
                            separated
                                    ? ZetaMemberLauncher.start(
                                            releasedMember(EngineConfig.ClusterRole.WORKER),
                                            null,
                                            new ResourceManagerDeployment())
                                    : null;
                    SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
                Awaitility.await()
                        .atMost(Duration.ofMinutes(1))
                        .until(() -> node.getServer().isCoordinatorActive());
                if (separated) {
                    assertEquals(
                            5801, node.getServer().getClusterBackend().localEndpoint().getPort());
                    assertEquals(
                            5802, worker.getServer().getClusterBackend().localEndpoint().getPort());
                    assertEquals(
                            node.getServer().getClusterBackend().localEndpoint(),
                            worker.getServer().getClusterBackend().coordinatorEndpoint());
                }
                Path jobFile = directory.resolve("stream.conf");
                Files.writeString(
                        jobFile,
                        "env { job.mode = STREAMING\n parallelism = 1\n checkpoint.interval = 1000 }\n"
                                + "source { FakeSource { row.num = 2\n schema = { fields { id = int } } } }\n"
                                + "sink { Console {} }");
                ClientJobProxy job =
                        client.createExecutionContext(jobFile.toString(), new JobConfig(), config)
                                .execute();
                Awaitility.await()
                        .atMost(Duration.ofMinutes(2))
                        .untilAsserted(
                                () -> {
                                    assertEquals(JobStatus.RUNNING, job.getJobStatus());
                                    CheckpointOverview overview =
                                            node.getServer()
                                                    .getEngineContext()
                                                    .getStateStores()
                                                    .auxiliary()
                                                    .checkpointOverviewStateStore()
                                                    .get(job.getJobId());
                                    assertNotNull(overview);
                                    PipelineCheckpointOverview pipeline =
                                            overview.getPipelines().get(1);
                                    assertNotNull(pipeline);
                                    assertNotNull(pipeline.getLatestCompleted());
                                });
                ReleasedClientProbe.assertStatus(
                        directory,
                        config.getHazelcastConfig().getClusterName(),
                        node.getServer().getClusterBackend().localEndpoint().getPort(),
                        job.getJobId(),
                        "RUNNING");
                ReleasedClientProbe.invoke(
                        directory,
                        config.getHazelcastConfig().getClusterName(),
                        node.getServer().getClusterBackend().localEndpoint().getPort(),
                        job.getJobId(),
                        "cancel",
                        "CANCELED");
                assertEquals(JobStatus.CANCELED, job.waitForJobComplete());
            }
        } finally {
            Common.setDeployMode(previousMode);
            restore("seatunnel.config", oldConfig);
            restore("seatunnel.config.dir", oldDirectory);
        }
    }

    private static SeaTunnelConfig releasedMember(EngineConfig.ClusterRole role) {
        SeaTunnelConfig config = (SeaTunnelConfig) EngineYaml.load(role);
        config.getEngineConfig().setClusterRole(role);
        if (role == EngineConfig.ClusterRole.WORKER) {
            config.configureWorkerRole();
        }
        return config;
    }

    private static void restore(String key, String previous) {
        if (previous == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, previous);
        }
    }
}
