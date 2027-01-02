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

package org.apache.seatunnel.engine.e2e;

import org.apache.seatunnel.api.source.SourceEnumeratorMetrics;
import org.apache.seatunnel.api.source.SourceReaderMetrics;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.e2e.timerflush.TimerFlushTestSinkWriter;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.observability.cdc.CdcProgressEnvelope;
import org.apache.seatunnel.engine.server.observability.cdc.CdcProgressOwner;
import org.apache.seatunnel.engine.server.observability.cdc.CdcProgressService;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.config.NetworkConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/** Keeps data delivery and diagnostic report ownership separate during master replacement. */
public class SourceProgressFailoverIT {
    @TempDir Path temporaryDirectory;
    private final DeployMode originalMode = Common.getDeployMode();
    private HazelcastInstanceImpl master;
    private HazelcastInstanceImpl standby;
    private HazelcastInstanceImpl worker;
    private SeaTunnelClient client;

    @Test
    void collectsRemoteReportsAfterMasterReplacement() throws Exception {
        TimerFlushTestSinkWriter.reset();
        String cluster = "progress-" + temporaryDirectory.getFileName();
        SeaTunnelConfig config = createServerConfig(cluster);
        master = SeaTunnelServerStarter.createMasterHazelcastInstance(config);
        String endpoint = address(master);
        SeaTunnelConfig backup = createServerConfig(cluster);
        join(backup, Collections.singletonList(endpoint));
        standby = SeaTunnelServerStarter.createMasterHazelcastInstance(backup);
        List<String> endpoints = Arrays.asList(endpoint, address(standby));
        SeaTunnelConfig workerConfig = createServerConfig(cluster);
        join(workerConfig, endpoints);
        worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig);
        Awaitility.await()
                .atMost(1, TimeUnit.MINUTES)
                .until(() -> master.getCluster().getMembers().size() == 3);
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(cluster);
        clientConfig.getNetworkConfig().setAddresses(endpoints);
        client = new SeaTunnelClient(clientConfig);
        Common.setDeployMode(DeployMode.CLUSTER);
        Path file = temporaryDirectory.resolve("reporting.conf");
        Files.writeString(
                file,
                "env { job.mode = STREAMING, checkpoint.interval = 2000, sink.flush.interval = 200 }\n"
                        + "source { ReportingFake { row.num = 1, split.num = 1, parallelism = 1, "
                        + "split.read-interval = 100, schema { fields { id = int } } } }\n"
                        + "sink { TimerFlushTest {} }");
        ClientJobProxy job =
                client.createExecutionContext(file.toString(), new JobConfig(), config).execute();
        long jobId = job.getJobId();
        Awaitility.await()
                .atMost(1, TimeUnit.MINUTES)
                .until(() -> job.getJobStatus() == JobStatus.RUNNING);
        SeaTunnelServer server = service(master);
        List<SubPlan> pipelines =
                server.getCoordinatorService()
                        .getJobMaster(job.getJobId())
                        .getPhysicalPlan()
                        .getPipelineList();
        Assertions.assertEquals(1, pipelines.size());
        SubPlan pipeline = pipelines.get(0);
        List<PhysicalVertex> sourceCoordinators =
                pipeline.getCoordinatorVertexList().stream()
                        .filter(
                                vertex ->
                                        vertex.getTaskGroup().getTasks().stream()
                                                .anyMatch(
                                                        SourceSplitEnumeratorTask.class
                                                                ::isInstance))
                        .collect(Collectors.toList());
        Assertions.assertEquals(1, sourceCoordinators.size());
        PhysicalVertex sourceCoordinator = sourceCoordinators.get(0);
        SourceSplitEnumeratorTask<?> enumeratorTask =
                (SourceSplitEnumeratorTask<?>)
                        sourceCoordinator.getTaskGroup().getTasks().stream()
                                .filter(SourceSplitEnumeratorTask.class::isInstance)
                                .findFirst()
                                .get();
        long sourceVertexId = enumeratorTask.getCdcProgressSourceVertexId();
        int pipelineId = pipeline.getPipelineId();
        Address workerAddress = worker.getCluster().getLocalMember().getAddress();
        Assertions.assertEquals(workerAddress, sourceCoordinator.getCurrentExecutionAddress());
        CdcProgressService previous = server.getCdcProgressService();
        awaitReports(previous, jobId, pipelineId, sourceVertexId);
        Awaitility.await()
                .atMost(1, TimeUnit.MINUTES)
                .until(() -> !TimerFlushTestSinkWriter.FLUSHED_ROWS.isEmpty());
        master.shutdown();
        master = null;
        TimerFlushTestSinkWriter.FLUSHED_ROWS.clear();
        CdcProgressService current = service(standby).getCdcProgressService();
        awaitReports(current, jobId, pipelineId, sourceVertexId);
        int before = ReportingFakeSourceFactory.generated.get();
        CdcProgressEnvelope<SourceReaderMetrics> reader =
                current.getReaderReports(jobId, pipelineId, sourceVertexId).get(0);
        CdcProgressEnvelope<SourceEnumeratorMetrics> enumerator =
                current.getEnumeratorReport(jobId, pipelineId, sourceVertexId);
        // An unregistered execution must not overwrite the active attempt, even with a higher
        // sequence.
        current.acceptReports(
                current.getGeneration(),
                workerAddress,
                CdcProgressOwner.READER,
                Collections.singletonList(
                        new CdcProgressEnvelope<>(
                                reader.getOwner(),
                                reader.getTaskLocation(),
                                sourceVertexId,
                                reader.getExecutionAttemptId() + 1,
                                Long.MAX_VALUE,
                                reader.getObservedAt(),
                                reader.getReport())));
        Awaitility.await()
                .atMost(1, TimeUnit.MINUTES)
                .untilAsserted(
                        () -> {
                            CdcProgressEnvelope<SourceReaderMetrics> next =
                                    current.getReaderReports(jobId, pipelineId, sourceVertexId)
                                            .get(0);
                            Assertions.assertEquals(
                                    reader.getExecutionAttemptId(), next.getExecutionAttemptId());
                            Assertions.assertTrue(
                                    next.getReportSequence() > reader.getReportSequence());
                            Assertions.assertTrue(
                                    current.getEnumeratorReport(jobId, pipelineId, sourceVertexId)
                                                    .getReportSequence()
                                            > enumerator.getReportSequence());
                            Assertions.assertTrue(
                                    TimerFlushTestSinkWriter.FLUSHED_ROWS.stream()
                                            .anyMatch(row -> (Integer) row.getField(0) > before));
                        });
        job.cancelJob();
        Awaitility.await()
                .atMost(1, TimeUnit.MINUTES)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(JobStatus.CANCELED, job.getJobStatus());
                            Assertions.assertTrue(
                                    current.getReaderReports(jobId, pipelineId, sourceVertexId)
                                            .isEmpty());
                            Assertions.assertNull(
                                    current.getEnumeratorReport(jobId, pipelineId, sourceVertexId));
                        });
    }

    private void awaitReports(CdcProgressService service, long job, int pipeline, long vertex) {
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    1, service.getReaderReports(job, pipeline, vertex).size());
                            Assertions.assertEquals(
                                    "reader",
                                    service.getReaderReports(job, pipeline, vertex)
                                            .get(0)
                                            .getReport()
                                            .getDetails()
                                            .get("fixture"));
                            Assertions.assertNotNull(
                                    service.getEnumeratorReport(job, pipeline, vertex));
                            Assertions.assertEquals(
                                    "enumerator",
                                    service.getEnumeratorReport(job, pipeline, vertex)
                                            .getReport()
                                            .getDetails()
                                            .get("fixture"));
                        });
    }

    private static SeaTunnelServer service(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static String address(HazelcastInstanceImpl node) {
        Address address = node.getCluster().getLocalMember().getAddress();
        return address.getHost() + ":" + address.getPort();
    }

    private static void join(SeaTunnelConfig config, List<String> members) {
        config.getHazelcastConfig()
                .getNetworkConfig()
                .getJoin()
                .getTcpIpConfig()
                .setEnabled(true)
                .setMembers(members);
    }

    private SeaTunnelConfig createServerConfig(String clusterName) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(clusterName);
        NetworkConfig network = config.getHazelcastConfig().getNetworkConfig();
        network.setPort(0);
        network.getJoin().getMulticastConfig().setEnabled(false);
        network.getJoin().getTcpIpConfig().setEnabled(false);
        network.getRestApiConfig().setEnabled(false);
        config.getEngineConfig().setBackupCount(1);
        config.getEngineConfig().setPrintExecutionInfoInterval(1);
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        config.getEngineConfig()
                .getCheckpointConfig()
                .getStorage()
                .getStoragePluginConfig()
                .put("namespace", temporaryDirectory.resolve("checkpoints").toString());
        return config;
    }

    @AfterEach
    void closeCluster() {
        Assertions.assertAll(
                () -> {
                    if (client != null) client.close();
                },
                () -> {
                    if (worker != null) worker.shutdown();
                },
                () -> {
                    if (standby != null) standby.shutdown();
                },
                () -> {
                    if (master != null) master.shutdown();
                },
                TimerFlushTestSinkWriter::reset,
                () -> Common.setDeployMode(originalMode));
    }
}
