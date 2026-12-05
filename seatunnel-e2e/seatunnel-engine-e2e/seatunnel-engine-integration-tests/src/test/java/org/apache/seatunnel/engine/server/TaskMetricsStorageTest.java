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

import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.config.NetworkConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class TaskMetricsStorageTest {
    @TempDir Path data;

    @Test
    void workerRecoversItsReportFromTheCoordinatorWithoutCreatingTheDistributedMetricsMap()
            throws Exception {
        int port = TestUtils.getAvailablePort(2);
        String cluster = "task-metrics-" + UUID.randomUUID();
        HazelcastInstanceImpl master =
                SeaTunnelServerStarter.createMasterHazelcastInstance(config(cluster, port, port));
        try {
            EngineMember owner = master.node.nodeEngine.getService(EngineMember.SERVICE_NAME);
            owner.awaitCoordinatorService(30000);
            HazelcastInstanceImpl worker =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            config(cluster, port + 1, port));
            try {
                EngineMember member = worker.node.nodeEngine.getService(EngineMember.SERVICE_NAME);
                TaskGroupLocation group = new TaskGroupLocation(20L, 1, 3L);
                TaskLocation task = new TaskLocation(group, 0, 0);
                SeaTunnelMetricsContext report = new SeaTunnelMetricsContext();
                report.counter("written").inc(7);
                member.getMemberBindings()
                        .workerExecutionGateway()
                        .reportMetrics(Map.of(task, report))
                        .get(30, TimeUnit.SECONDS);
                TaskExecutionContext context =
                        new TaskExecutionContext(
                                null,
                                member.getEngineContext(),
                                member.getTaskExecutionService(),
                                member.getMemberBindings().workerTaskGateway());
                assertEquals(
                        7L, context.getOrCreateMetricsContext(task).counter("written").getCount());
                assertEquals("rocksdb", owner.taskMetricsBackendIdentifier());
                assertEquals("hazelcast", owner.checkpointOverviewBackendIdentifier());
                assertEquals(
                        "hazelcast", owner.getEngineContext().getStateStores().backendIdentifier());
                assertEquals(
                        1L,
                        owner.getEngineContext()
                                .getStateStores()
                                .metricsSnapshotStore()
                                .localStatistics()
                                .orElseThrow()
                                .getOwnedEntries());
                assertFalse(
                        member.getEngineContext()
                                .getStateStores()
                                .metricsSnapshotStore()
                                .localStatistics()
                                .isPresent());
                owner.removeMetrics(group.getPipelineLocation());
                assertEquals(
                        0L, context.getOrCreateMetricsContext(task).counter("written").getCount());
                assertFalse(
                        master.getDistributedObjects().stream()
                                .anyMatch(
                                        object ->
                                                EngineStateStoreNames.RUNNING_JOB_METRICS.equals(
                                                        object.getName())));
            } finally {
                worker.shutdown();
            }
        } finally {
            master.shutdown();
        }
    }

    private SeaTunnelConfig config(String cluster, int port, int masterPort) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        config.getEngineConfig().setTaskMetricsBackend("rocksdb");
        config.getEngineConfig().setRocksdbDir(data.toString());
        config.getHazelcastConfig().setClusterName(cluster);
        NetworkConfig network = config.getHazelcastConfig().getNetworkConfig();
        network.setPort(port).setPortAutoIncrement(false);
        network.getJoin().getMulticastConfig().setEnabled(false);
        network.getJoin()
                .getTcpIpConfig()
                .setEnabled(true)
                .setMembers(List.of("127.0.0.1:" + masterPort));
        return config;
    }
}
