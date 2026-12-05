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
import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.SeaTunnelHazelcastClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.YamlSeaTunnelConfigBuilder;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetCoordinatorMemberCodec;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.RunningSeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.ZetaMemberLauncher;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDeployment;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.config.Config;
import io.kubernetes.client.openapi.ApiException;
import io.kubernetes.client.openapi.apis.CoordinationV1Api;

import java.io.ByteArrayInputStream;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercises the Kubernetes election independently of the Hazelcast failover test suite. */
class KubernetesCoordinatorElectionIT {
    @TempDir Path directory;
    private DeployMode previousMode;

    @BeforeEach
    void setClusterMode() {
        previousMode = Common.getDeployMode();
        Common.setDeployMode(DeployMode.CLUSTER);
    }

    @AfterEach
    void restoreDeployMode() {
        Common.setDeployMode(previousMode);
    }

    @Test
    void oneSelectorUsesDefaultCredentialsAndClusterScopedLeaseName() throws Exception {
        String clusterName = "lease-defaults-" + UUID.randomUUID();
        String leaseName =
                "seatunnel-" + UUID.nameUUIDFromBytes(clusterName.getBytes(StandardCharsets.UTF_8));
        Path namespaceFile = Path.of("/var/run/secrets/kubernetes.io/serviceaccount/namespace");
        String namespace =
                Files.isRegularFile(namespaceFile)
                        ? Files.readString(namespaceFile).trim()
                        : "default";
        String yaml = "seatunnel:\n  engine:\n    cluster:\n      backend: kubernetes\n";
        CoordinationV1Api leases =
                new CoordinationV1Api(io.kubernetes.client.util.Config.defaultClient());
        SeaTunnelConfig config =
                configuration(
                        yaml, clusterName, freePort(), EngineConfig.ClusterRole.MASTER_AND_WORKER);
        try (RunningSeaTunnelServer node = start(config)) {
            Awaitility.await()
                    .atMost(Duration.ofMinutes(1))
                    .untilAsserted(
                            () -> {
                                assertTrue(node.getServer().isCoordinatorActive());
                                String port =
                                        leases.readNamespacedLease(leaseName, namespace, null)
                                                .getMetadata()
                                                .getAnnotations()
                                                .get("seatunnel.apache.org/coordinator-port");
                                assertEquals(
                                        Integer.toString(endpoint(node.getServer()).getPort()),
                                        port);
                            });
        } finally {
            try {
                leases.deleteNamespacedLease(
                        leaseName, namespace, null, null, null, null, null, null);
            } catch (ApiException failure) {
                if (failure.getCode() != 404) {
                    throw failure;
                }
            }
        }
    }

    @Test
    void leaseMovesWhileBothMastersAndTheWorkerRemainOnline() throws Exception {
        try (LeaseTestNamespace ns = new LeaseTestNamespace(directory)) {
            Path a = ns.account("first");
            Path b = ns.account("second");
            Path w = ns.account("worker");
            // Even with permission to write a Lease, a worker must never campaign.
            ns.allowElection("worker");
            ns.allowElection("second");
            int port = freePort();
            SeaTunnelConfig ca = config(ns, a, port, EngineConfig.ClusterRole.MASTER);
            SeaTunnelConfig cb = config(ns, b, port, EngineConfig.ClusterRole.MASTER);
            SeaTunnelConfig cw = config(ns, w, port, EngineConfig.ClusterRole.WORKER);
            try (RunningSeaTunnelServer first = start(ca);
                    RunningSeaTunnelServer second = start(cb);
                    RunningSeaTunnelServer worker = start(cw);
                    SeaTunnelClient client = client(ns.name, port)) {
                EngineMember masterA = first.getServer();
                EngineMember masterB = second.getServer();
                EngineMember workerMember = worker.getServer();
                awaitLeader(ns, masterB, masterA, workerMember);
                assertMembershipReport(ns.name, port, masterA, masterB);
                ClientJobProxy job = submit(client, ca, "stream");
                long id = job.getJobId();
                Path output = directory.resolve("output");
                Awaitility.await()
                        .atMost(Duration.ofMinutes(3))
                        .untilAsserted(
                                () -> {
                                    assertEquals(JobStatus.RUNNING, job.getJobStatus());
                                    assertEquals(
                                            20L,
                                            FileUtils.getFileLineNumberFromDir(output.toString())
                                                    .longValue());
                                    assertNotNull(completed(masterB, id));
                                });
                ReleasedClientProbe.assertStatus(directory, ns.name, port, id, "RUNNING");
                long before = completed(masterB, id).getCheckpointId();
                ns.stopRenewals("second");
                ns.allowElection("first");
                awaitLeader(ns, masterA, masterB, workerMember);
                assertMembershipReport(ns.name, port, masterA, masterA);
                long switched = System.currentTimeMillis();
                Awaitility.await()
                        .atMost(Duration.ofMinutes(3))
                        .untilAsserted(
                                () -> {
                                    assertEquals(JobStatus.RUNNING, job.getJobStatus());
                                    CheckpointInfo after = completed(masterA, id);
                                    assertNotNull(after);
                                    assertTrue(
                                            after.getCheckpointId() > before
                                                    && after.getTriggerTimestamp() >= switched);
                                    assertEquals(
                                            20L,
                                            FileUtils.getFileLineNumberFromDir(output.toString())
                                                    .longValue());
                                });
                ReleasedClientProbe.assertStatus(directory, ns.name, port, id, "RUNNING");
                ReleasedClientProbe.invoke(
                        directory, ns.name, port, id, "savepoint", "SAVEPOINT_DONE");
                Awaitility.await()
                        .atMost(Duration.ofMinutes(2))
                        .untilAsserted(
                                () -> assertEquals(JobStatus.SAVEPOINT_DONE, job.getJobStatus()));
                long restoredAt = System.currentTimeMillis();
                ClientJobProxy restored =
                        client.restoreExecutionContext(
                                        directory.resolve("job.conf").toString(),
                                        new JobConfig(),
                                        ca,
                                        id)
                                .execute();
                assertEquals(id, restored.getJobId());
                Awaitility.await()
                        .atMost(Duration.ofMinutes(2))
                        .untilAsserted(
                                () -> {
                                    assertEquals(JobStatus.RUNNING, restored.getJobStatus());
                                    CheckpointInfo checkpoint = completed(masterA, id);
                                    assertNotNull(checkpoint);
                                    assertTrue(checkpoint.getTriggerTimestamp() >= restoredAt);
                                    assertEquals(
                                            20L,
                                            FileUtils.getFileLineNumberFromDir(output.toString())
                                                    .longValue());
                                });
                restored.cancelJob();
                assertEquals(JobStatus.CANCELED, restored.waitForJobComplete());
            }
        }
    }

    @Test
    void batchFinishesWithExactOutputAfterTheLeaseHolderExits() throws Exception {
        try (LeaseTestNamespace ns = new LeaseTestNamespace(directory)) {
            Path a = ns.account("first");
            Path b = ns.account("second");
            Path w = ns.account("worker");
            ns.allowElection("first");
            int port = freePort();
            SeaTunnelConfig ca = config(ns, a, port, EngineConfig.ClusterRole.MASTER);
            try (RunningSeaTunnelServer first = start(ca);
                    RunningSeaTunnelServer second =
                            start(config(ns, b, port, EngineConfig.ClusterRole.MASTER));
                    RunningSeaTunnelServer worker =
                            start(config(ns, w, port, EngineConfig.ClusterRole.WORKER));
                    SeaTunnelClient client = client(ns.name, port)) {
                awaitLeader(ns, first.getServer(), second.getServer(), worker.getServer());
                Path input = Files.createDirectory(directory.resolve("input"));
                for (int part = 0; part < 50; part++) {
                    List<String> rows =
                            IntStream.range(part * 20, (part + 1) * 20)
                                    .mapToObj(Integer::toString)
                                    .collect(Collectors.toList());
                    Files.write(input.resolve("part-" + part + ".txt"), rows);
                }
                ClientJobProxy job = submit(client, ca, "batch");
                long id = job.getJobId();
                Awaitility.await()
                        .atMost(Duration.ofMinutes(3))
                        .untilAsserted(
                                () -> {
                                    assertEquals(JobStatus.RUNNING, job.getJobStatus());
                                    assertNotNull(completed(first.getServer(), id));
                                });
                ns.allowElection("second");
                ((SeaTunnelServer) first.getServer())
                        .getNodeEngine()
                        .getHazelcastInstance()
                        .getLifecycleService()
                        .terminate();
                Awaitility.await()
                        .atMost(Duration.ofMinutes(2))
                        .untilAsserted(
                                () -> {
                                    assertTrue(second.getServer().isMasterNode());
                                    assertFalse(worker.getServer().isMasterNode());
                                    assertEquals(
                                            endpoint(second.getServer()),
                                            worker.getServer()
                                                    .getClusterBackend()
                                                    .coordinatorEndpoint());
                                });
                Awaitility.await()
                        .atMost(Duration.ofMinutes(5))
                        .untilAsserted(() -> assertEquals(JobStatus.FINISHED, job.getJobStatus()));
                List<Integer> committed = new ArrayList<>();
                try (Stream<Path> files = Files.walk(directory.resolve("output"))) {
                    for (Path file :
                            files.filter(Files::isRegularFile).collect(Collectors.toList())) {
                        for (String line : Files.readAllLines(file)) {
                            committed.add(Integer.valueOf(line));
                        }
                    }
                }
                Collections.sort(committed);
                assertEquals(
                        IntStream.range(0, 1000).boxed().collect(Collectors.toList()), committed);
            }
        }
    }

    private SeaTunnelConfig config(
            LeaseTestNamespace ns, Path kubeconfig, int port, EngineConfig.ClusterRole role) {
        String yaml =
                "seatunnel:\n  engine:\n    cluster:\n      backend: kubernetes\n      kubernetes:\n"
                        + "        namespace: "
                        + ns.name
                        + "\n        lease-name: "
                        + LeaseTestNamespace.LEASE
                        + "\n        kubeconfig: "
                        + kubeconfig
                        + "\n    http:\n      enable-http: false\n"
                        + "    slot-service:\n      dynamic-slot: true\n    checkpoint:\n      storage:\n        type: localfile\n"
                        + "        plugin-config:\n          namespace: "
                        + directory.resolve("checkpoints")
                        + "\n";
        return configuration(yaml, ns.name, port, role);
    }

    private static SeaTunnelConfig configuration(
            String yaml, String name, int port, EngineConfig.ClusterRole role) {
        Config network = new Config().setClusterName(name);
        network.getNetworkConfig().setPort(port).setPortAutoIncrement(true);
        network.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        network.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        network.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        network.getNetworkConfig()
                .getJoin()
                .getTcpIpConfig()
                .setEnabled(true)
                .addMember("127.0.0.1:" + port);
        SeaTunnelConfig config =
                new YamlSeaTunnelConfigBuilder(
                                new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)))
                        .build(new SeaTunnelConfig(), () -> network);
        config.getEngineConfig().setClusterRole(role);
        if (role == EngineConfig.ClusterRole.WORKER) {
            config.configureWorkerRole();
        }
        return config;
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static RunningSeaTunnelServer start(SeaTunnelConfig config) {
        return ZetaMemberLauncher.start(config, null, new ResourceManagerDeployment());
    }

    private static SeaTunnelClient client(String name, int port) {
        ClientConfig config = new ClientConfig().setClusterName(name);
        config.getNetworkConfig().addAddress("127.0.0.1:" + port);
        return new SeaTunnelClient(config);
    }

    private ClientJobProxy submit(SeaTunnelClient client, SeaTunnelConfig config, String template)
            throws Exception {
        Files.createDirectories(directory.resolve("output"));
        Path file = directory.resolve("job.conf");
        Path source =
                Path.of(getClass().getResource("/lease-election/" + template + ".conf").toURI());
        Files.writeString(
                file, Files.readString(source).replace("__WORK_DIR__", directory.toString()));
        JobConfig job = new JobConfig();
        job.setName("lease-" + UUID.randomUUID());
        return client.createExecutionContext(file.toString(), job, config).execute();
    }

    private static MemberEndpoint endpoint(EngineMember member) {
        return member.getClusterBackend().localEndpoint();
    }

    private static void awaitLeader(
            LeaseTestNamespace ns, EngineMember leader, EngineMember standby, EngineMember worker) {
        Awaitility.await()
                .atMost(Duration.ofMinutes(2))
                .untilAsserted(
                        () -> {
                            assertEquals(
                                    String.valueOf(endpoint(leader).getPort()), ns.leasePort());
                            assertTrue(leader.isMasterNode() && leader.isCoordinatorActive());
                            assertFalse(standby.isMasterNode() || standby.isCoordinatorActive());
                            assertFalse(worker.isMasterNode());
                            assertEquals(
                                    endpoint(leader),
                                    worker.getClusterBackend().coordinatorEndpoint());
                            assertEquals(
                                    endpoint(leader),
                                    standby.getClusterBackend().coordinatorEndpoint());
                        });
    }

    private static void assertMembershipReport(
            String cluster, int port, EngineMember transportMaster, EngineMember elected) {
        SeaTunnelServer entry = (SeaTunnelServer) transportMaster;
        assertEquals(
                entry.getNodeEngine().getThisAddress(), entry.getNodeEngine().getMasterAddress());
        ClientConfig config = new ClientConfig().setClusterName(cluster);
        config.getNetworkConfig().addAddress("127.0.0.1:" + port);
        SeaTunnelHazelcastClient client = new SeaTunnelHazelcastClient(config);
        try {
            String coordinatorId =
                    client.requestOnMasterAndDecodeResponse(
                            SeaTunnelGetCoordinatorMemberCodec.encodeRequest(),
                            SeaTunnelGetCoordinatorMemberCodec::decodeResponse);
            assertEquals(
                    ((SeaTunnelServer) elected)
                            .getNodeEngine()
                            .getLocalMember()
                            .getUuid()
                            .toString(),
                    coordinatorId);
        } finally {
            client.shutdown();
        }
    }

    private static CheckpointInfo completed(EngineMember master, long id) {
        CheckpointOverview overview =
                master.getEngineContext()
                        .getStateStores()
                        .auxiliary()
                        .checkpointOverviewStateStore()
                        .get(id);
        PipelineCheckpointOverview pipeline =
                overview == null ? null : overview.getPipelines().get(1);
        return pipeline == null ? null : pipeline.getLatestCompleted();
    }
}
