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

package org.apache.seatunnel.core.starter.seatunnel;

import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.api.event.EventProcessor;
import org.apache.seatunnel.api.source.event.ReaderOpenEvent;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.cluster.lease.WorkerLeaseConfig;
import org.apache.seatunnel.engine.cluster.lease.WorkerLeaseManager;
import org.apache.seatunnel.engine.cluster.metadata.MetadataDirectoryFormat;
import org.apache.seatunnel.engine.cluster.raft.RatisControlPlane;
import org.apache.seatunnel.engine.cluster.rpc.InMemoryRpcDispatcher;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.EngineClientConfig;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.SeatunnelApplicationConfig;
import org.apache.seatunnel.engine.common.config.cluster.ClusterBackend;
import org.apache.seatunnel.engine.common.config.cluster.ClusterConfig;
import org.apache.seatunnel.engine.common.config.cluster.ClusterWorkerConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerVoter;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.ConnectorJarType;
import org.apache.seatunnel.engine.rpc.GrpcRpcClient;
import org.apache.seatunnel.engine.rpc.GrpcRpcServer;
import org.apache.seatunnel.engine.rpc.HandshakeResponse;
import org.apache.seatunnel.engine.rpc.StaticCoordinatorDirectory;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.resourcemanager.QuorumResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.rpc.CoordinatorRpc;
import org.apache.seatunnel.engine.server.rpc.GrpcWorkerRpcTransport;
import org.apache.seatunnel.engine.server.rpc.MembershipRpc;
import org.apache.seatunnel.engine.server.rpc.TaskRpc;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

class QuorumWorkerNodeTest {

    @TempDir Path tempDir;

    @Test
    void startsAWorkerWithoutHazelcastAndServesTaskRpc() throws Exception {
        String raftAddress = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("worker-node");
        SeaTunnelConfig controllerConfig =
                controllerConfig(metadataDirectory, ControllerVoter.parse("1@" + raftAddress));

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(controllerConfig);
                SeaTunnelQuorumController.ControllerRpc controllerRpc =
                        SeaTunnelQuorumController.startRpc(controllerConfig, plane)) {
            await(plane.server()::isLeaderReady, 30_000, "ready leader");

            SeaTunnelConfig workerConfig = workerConfig(controllerConfig);
            try (QuorumWorkerNode node = QuorumWorkerNode.start(workerConfig)) {
                Assertions.assertTrue(node.isRunning());
                Assertions.assertTrue(node.getEpoch() > 0);
                Assertions.assertFalse(node.isIsolated());
                Assertions.assertTrue(node.getWorkerAddress().startsWith("127.0.0.1:"));
                Assertions.assertEquals(-1, node.getHttpPort());
                Assertions.assertNotNull(node.getSlotService());
                Assertions.assertNotNull(node.getTaskExecutionService());
                Assertions.assertNull(node.getTaskExecutionService().getNodeEngine());
                Assertions.assertFalse(node.taskIsEnded(new TaskGroupLocation(1L, 1, 1L)));

                String clusterId =
                        MetadataDirectoryFormat.readClusterId(metadataDirectory).orElseThrow();
                try (GrpcRpcClient client =
                        GrpcRpcClient.builder()
                                .setClusterId(clusterId)
                                .setCoordinatorDirectory(
                                        new StaticCoordinatorDirectory(false, null))
                                .build()) {
                    HandshakeResponse handshake = client.handshake(node.getWorkerAddress());
                    Assertions.assertTrue(handshake.isAccepted());

                    byte[] response =
                            client.call(
                                    node.getWorkerAddress(),
                                    TaskRpc.TASK_GROUP_EXECUTING,
                                    0,
                                    TaskRpc.encodeTaskGroupExecutingRequest(
                                            new TaskGroupLocation(1L, 1, 1L)));
                    Assertions.assertFalse(TaskRpc.decodeBooleanResponse(response));
                }
            }
        }
    }

    @Test
    void servesRestApiOnTheQuorumController() throws Exception {
        String raftAddress = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("rest");
        SeaTunnelConfig controllerConfig =
                controllerConfig(metadataDirectory, ControllerVoter.parse("1@" + raftAddress));
        int httpPort =
                freePortExcluding(
                        controllerConfig
                                .getEngineConfig()
                                .getClusterConfig()
                                .getController()
                                .getRpcPort());
        controllerConfig.getEngineConfig().setHttpConfig(new HttpConfig());
        controllerConfig.getEngineConfig().getHttpConfig().setEnabled(true);
        controllerConfig.getEngineConfig().getHttpConfig().setPort(httpPort);

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(controllerConfig);
                SeaTunnelQuorumController.ControllerRpc controllerRpc =
                        SeaTunnelQuorumController.startRpc(controllerConfig, plane)) {
            await(plane.server()::isLeaderReady, 30_000, "ready leader");
            Assertions.assertEquals(httpPort, controllerRpc.getNode().getHttpPort());

            HttpClient client = HttpClient.newHttpClient();

            HttpResponse<String> overview = get(client, httpPort, "/overview");
            Assertions.assertEquals(200, overview.statusCode(), overview.body());
            Assertions.assertTrue(
                    overview.body().contains("\"runningJobs\":\"0\""), overview.body());
            Assertions.assertTrue(overview.body().contains("\"totalSlot\":\"0\""), overview.body());

            HttpResponse<String> runningJobs = get(client, httpPort, "/running-jobs");
            Assertions.assertEquals(200, runningJobs.statusCode(), runningJobs.body());
            Assertions.assertEquals("[]", runningJobs.body().trim());

            HttpResponse<String> workerResources = get(client, httpPort, "/resource/workers");
            Assertions.assertEquals(200, workerResources.statusCode(), workerResources.body());
            Assertions.assertTrue(
                    workerResources.body().contains("\"workers\""), workerResources.body());
        }
    }

    @Test
    void startsBothRestListenersWhenTheControllerSharesTheProcess() throws Exception {
        String raftAddress = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("merged-rest");
        SeaTunnelConfig config =
                controllerConfig(metadataDirectory, ControllerVoter.parse("1@" + raftAddress));
        int raftPort = Integer.parseInt(raftAddress.substring(raftAddress.lastIndexOf(':') + 1));
        int httpPort =
                freePortExcluding(
                        config.getEngineConfig().getClusterConfig().getController().getRpcPort(),
                        raftPort);
        HttpConfig httpConfig = new HttpConfig();
        httpConfig.setEnabled(true);
        httpConfig.setPort(httpPort);
        config.getEngineConfig().setHttpConfig(httpConfig);
        config.getEngineConfig().setClusterRole(EngineConfig.ClusterRole.MASTER_AND_WORKER);

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(config);
                SeaTunnelQuorumController.ControllerRpc controllerRpc =
                        SeaTunnelQuorumController.startRpc(config, plane)) {
            await(plane.server()::isLeaderReady, 30_000, "ready leader");
            Assertions.assertEquals(httpPort, controllerRpc.getNode().getHttpPort());

            // Starting the controller pins the role to MASTER; the merged process restores it for
            // the worker that runs in the same JVM.
            config.getEngineConfig().setClusterRole(EngineConfig.ClusterRole.MASTER_AND_WORKER);
            try (QuorumWorkerNode node = QuorumWorkerNode.start(config)) {
                Assertions.assertTrue(node.isRunning());
                Assertions.assertTrue(node.getHttpPort() > 0);
                Assertions.assertNotEquals(httpPort, node.getHttpPort());

                HttpResponse<String> threads =
                        get(HttpClient.newHttpClient(), node.getHttpPort(), "/thread-dump");
                Assertions.assertEquals(200, threads.statusCode(), threads.body());
            }
        }
    }

    @Test
    void servesRestApiOnTheQuorumWorkerAndForwardsCoordinatorReads() throws Exception {
        String raftAddress = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("worker-rest");
        SeaTunnelConfig controllerConfig =
                controllerConfig(metadataDirectory, ControllerVoter.parse("1@" + raftAddress));
        int controllerHttpPort =
                freePortExcluding(
                        controllerConfig
                                .getEngineConfig()
                                .getClusterConfig()
                                .getController()
                                .getRpcPort());
        controllerConfig.getEngineConfig().setHttpConfig(new HttpConfig());
        controllerConfig.getEngineConfig().getHttpConfig().setEnabled(true);
        controllerConfig.getEngineConfig().getHttpConfig().setPort(controllerHttpPort);

        SeaTunnelConfig workerConfig = workerConfig(controllerConfig);
        int workerHttpPort =
                freePortExcluding(
                        controllerConfig
                                .getEngineConfig()
                                .getClusterConfig()
                                .getController()
                                .getRpcPort(),
                        controllerHttpPort);
        workerConfig.getEngineConfig().setHttpConfig(new HttpConfig());
        workerConfig.getEngineConfig().getHttpConfig().setEnabled(true);
        workerConfig.getEngineConfig().getHttpConfig().setPort(workerHttpPort);

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(controllerConfig);
                SeaTunnelQuorumController.ControllerRpc controllerRpc =
                        SeaTunnelQuorumController.startRpc(controllerConfig, plane)) {
            await(plane.server()::isLeaderReady, 30_000, "ready leader");
            try (QuorumWorkerNode node = QuorumWorkerNode.start(workerConfig)) {
                Assertions.assertEquals(workerHttpPort, node.getHttpPort());

                HttpClient client = HttpClient.newHttpClient();

                HttpResponse<String> threadDump = get(client, workerHttpPort, "/thread-dump");
                Assertions.assertEquals(200, threadDump.statusCode(), threadDump.body());
                Assertions.assertTrue(
                        threadDump.body().contains("\"threadName\""), threadDump.body());

                HttpResponse<String> runningThreads =
                        get(client, workerHttpPort, "/running-threads");
                Assertions.assertEquals(200, runningThreads.statusCode(), runningThreads.body());

                HttpResponse<String> metrics = get(client, workerHttpPort, "/metrics");
                Assertions.assertEquals(200, metrics.statusCode(), metrics.body());

                // The controller discovers a worker's REST port from the worker itself, not from
                // the leader, so cluster-wide log fan-out can reach this node.
                String clusterId =
                        MetadataDirectoryFormat.readClusterId(metadataDirectory).orElseThrow();
                try (GrpcRpcClient rpc =
                        GrpcRpcClient.builder()
                                .setClusterId(clusterId)
                                .setCoordinatorDirectory(
                                        new StaticCoordinatorDirectory(false, null))
                                .build()) {
                    int discovered =
                            CoordinatorRpc.decodeNodeHttpPortResponse(
                                    rpc.call(
                                            node.getWorkerAddress(),
                                            CoordinatorRpc.NODE_HTTP_PORT,
                                            0L,
                                            CoordinatorRpc.encodeNodeHttpPortRequest()));
                    Assertions.assertEquals(workerHttpPort, discovered);
                }

                // Coordinator-bound reads are proxied to the leader and must look identical.
                HttpResponse<String> overview = get(client, workerHttpPort, "/overview");
                Assertions.assertEquals(200, overview.statusCode(), overview.body());
                Assertions.assertTrue(
                        overview.body().contains("\"runningJobs\":\"0\""), overview.body());
                Assertions.assertEquals(
                        "[]", get(client, workerHttpPort, "/running-jobs").body().trim());
            }
        }
    }

    private static HttpResponse<String> get(HttpClient client, int port, String path)
            throws Exception {
        return client.send(
                HttpRequest.newBuilder()
                        .uri(URI.create("http://127.0.0.1:" + port + path))
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void reportsFromAWorkerLandInTheControllerNode() throws Exception {
        String raftAddress = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("reports");
        SeaTunnelConfig controllerConfig =
                controllerConfig(metadataDirectory, ControllerVoter.parse("1@" + raftAddress));

        List<Event> reportedEvents = Collections.synchronizedList(new ArrayList<>());
        EventProcessor eventProcessor =
                new EventProcessor() {
                    @Override
                    public void process(Event event) {
                        reportedEvents.add(event);
                    }

                    @Override
                    public void close() {}
                };

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(controllerConfig);
                SeaTunnelQuorumController.ControllerRpc controllerRpc =
                        SeaTunnelQuorumController.startRpc(
                                controllerConfig, plane, eventProcessor)) {
            await(plane.server()::isLeaderReady, 30_000, "ready leader");

            try (QuorumWorkerNode node = QuorumWorkerNode.start(workerConfig(controllerConfig))) {
                Assertions.assertTrue(node.isRunning());

                String clusterId =
                        MetadataDirectoryFormat.readClusterId(metadataDirectory).orElseThrow();
                try (GrpcRpcClient client =
                        GrpcRpcClient.builder()
                                .setClusterId(clusterId)
                                .setCoordinatorDirectory(
                                        new StaticCoordinatorDirectory(
                                                true, controllerRpc.getAddress()))
                                .build()) {
                    TaskLocation location =
                            new TaskLocation(new TaskGroupLocation(11L, 1, 2L), 0, 0);
                    SeaTunnelMetricsContext metrics = new SeaTunnelMetricsContext();
                    metrics.counter("records").inc(3);
                    Map<TaskLocation, SeaTunnelMetricsContext> snapshot = new HashMap<>();
                    snapshot.put(location, metrics);

                    CoordinatorRpc.decodeEmptyResponse(
                            client.call(
                                    controllerRpc.getAddress(),
                                    CoordinatorRpc.REPORT_METRICS,
                                    0,
                                    CoordinatorRpc.encodeMetricsSnapshotRequest(snapshot)));

                    SeaTunnelMetricsContext stored =
                            controllerRpc
                                    .getNode()
                                    .getEngineContext()
                                    .getStateStores()
                                    .metricsSnapshotStore()
                                    .get(location);
                    Assertions.assertNotNull(stored);
                    Assertions.assertEquals(3L, stored.counter("records").getCount());

                    CoordinatorRpc.decodeEmptyResponse(
                            client.call(
                                    controllerRpc.getAddress(),
                                    CoordinatorRpc.REPORT_JOB_EVENTS,
                                    0,
                                    CoordinatorRpc.encodeJobEventsRequest(
                                            Collections.singletonList(new ReaderOpenEvent()))));

                    Assertions.assertEquals(1, reportedEvents.size());
                    Assertions.assertTrue(reportedEvents.get(0) instanceof ReaderOpenEvent);
                }
            }
        }
    }

    @Test
    void allocatesAndReleasesASlotOnTheWorkerOverTheEngineTransport() throws Exception {
        String raftAddress = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("slots");
        SeaTunnelConfig controllerConfig =
                controllerConfig(metadataDirectory, ControllerVoter.parse("1@" + raftAddress));

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(controllerConfig);
                SeaTunnelQuorumController.ControllerRpc controllerRpc =
                        SeaTunnelQuorumController.startRpc(controllerConfig, plane)) {
            await(plane.server()::isLeaderReady, 30_000, "ready leader");

            SeaTunnelConfig workerConfig = workerConfig(controllerConfig);
            try (QuorumWorkerNode node = QuorumWorkerNode.start(workerConfig)) {
                String clusterId =
                        MetadataDirectoryFormat.readClusterId(metadataDirectory).orElseThrow();
                try (GrpcRpcClient client =
                                GrpcRpcClient.builder()
                                        .setClusterId(clusterId)
                                        .setCoordinatorDirectory(
                                                new StaticCoordinatorDirectory(false, null))
                                        .build();
                        GrpcWorkerRpcTransport transport =
                                new GrpcWorkerRpcTransport(client, () -> 0L)) {
                    QuorumResourceManager manager =
                            new QuorumResourceManager(
                                    workerConfig.getEngineConfig(),
                                    plane.coordinator().membership(),
                                    transport);
                    try {
                        manager.init();

                        Address workerAddress = address(node.getWorkerAddress());
                        Assertions.assertNotNull(
                                manager.getRegisterWorker().get(workerAddress),
                                "the worker profile must be registered from the membership");

                        ResourceProfile request =
                                new ResourceProfile(CPU.of(0), Memory.of(64L * 1024 * 1024));
                        List<SlotProfile> slots =
                                manager.applyResources(1L, Collections.singletonList(request), null)
                                        .get(30, TimeUnit.SECONDS);

                        Assertions.assertEquals(1, slots.size());
                        Assertions.assertEquals(workerAddress, slots.get(0).getWorker());
                        Assertions.assertEquals(1L, slots.get(0).getOwnerJobID());

                        manager.releaseResources(1L, slots).get(30, TimeUnit.SECONDS);
                        Assertions.assertTrue(
                                manager.getRegisterWorker()
                                                .get(workerAddress)
                                                .getAssignedSlots()
                                                .length
                                        == 0);
                    } finally {
                        manager.close();
                    }
                }
            }
        }
    }

    @Test
    void isolatesAndStopsWhenTheLeaseCannotBeRenewed() throws Exception {
        String raftAddress = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("isolation");
        SeaTunnelConfig controllerConfig =
                controllerConfig(metadataDirectory, ControllerVoter.parse("1@" + raftAddress));
        controllerConfig
                .getEngineConfig()
                .getClusterConfig()
                .getController()
                .setElectionTimeoutMillis(100L);

        RatisControlPlane plane = SeaTunnelQuorumController.start(controllerConfig);
        SeaTunnelQuorumController.ControllerRpc controllerRpc = null;
        QuorumWorkerNode node = null;
        try {
            controllerRpc = SeaTunnelQuorumController.startRpc(controllerConfig, plane);
            await(plane.server()::isLeaderReady, 30_000, "ready leader");

            SeaTunnelConfig workerConfig = workerConfig(controllerConfig);
            ClusterWorkerConfig worker =
                    workerConfig.getEngineConfig().getClusterConfig().getWorker();
            worker.setHeartbeatIntervalMillis(100L);
            worker.setLeaseTimeoutMillis(600L);
            node = QuorumWorkerNode.start(workerConfig);

            // Stop the controller's RPC surface so every heartbeat fails from now on.
            controllerRpc.close();
            controllerRpc = null;
            plane.close();
            plane = null;

            QuorumWorkerNode startedNode = node;
            await(startedNode::isIsolated, 20_000, "worker isolation");
            Assertions.assertFalse(startedNode.isRunning());
        } finally {
            if (node != null) {
                node.close();
            }
            if (controllerRpc != null) {
                controllerRpc.close();
            }
            if (plane != null) {
                plane.close();
            }
        }
    }

    @Test
    void acceptedHeartbeatsDoNotIsolateTheWorker() throws Exception {
        try (LeaseCoordinator coordinator = new LeaseCoordinator();
                QuorumWorkerMembership worker = coordinator.startWorker(60_000L)) {
            AtomicInteger isolations = new AtomicInteger();
            worker.setIsolationListener(isolations::incrementAndGet);

            await(() -> coordinator.accepted.get() >= 1, 10_000, "a first accepted heartbeat");
            int accepted = coordinator.accepted.get();
            int rejected = coordinator.rejected.get();
            await(() -> coordinator.accepted.get() >= accepted + 5, 10_000, "accepted heartbeats");
            Assertions.assertEquals(rejected, coordinator.rejected.get());
            Assertions.assertEquals(0, isolations.get());
            Assertions.assertFalse(worker.isIsolated());
        }
    }

    @Test
    void isolatesOnceWhenTheCoordinatorRejectsAFencedWorker() throws Exception {
        // The worker-side timeout is far away, so only the rejection can isolate the worker.
        try (LeaseCoordinator coordinator = new LeaseCoordinator();
                QuorumWorkerMembership worker = coordinator.startWorker(60_000L)) {
            AtomicInteger isolations = new AtomicInteger();
            worker.setIsolationListener(isolations::incrementAndGet);

            int before = coordinator.rejected.get();
            coordinator.expireLease();
            await(() -> coordinator.rejected.get() > before, 10_000, "a rejected heartbeat");
            await(() -> isolations.get() >= 1, 5_000, "isolation after the rejection");
            Assertions.assertTrue(worker.isIsolated());

            int rejected = coordinator.rejected.get();
            Thread.sleep(500L);
            Assertions.assertEquals(1, isolations.get());
            Assertions.assertEquals(rejected, coordinator.rejected.get());
        }
    }

    @Test
    void isolatesOnlyAfterItsOwnTimeoutWhenHeartbeatsCannotBeSent() throws Exception {
        LeaseCoordinator coordinator = new LeaseCoordinator();
        try (QuorumWorkerMembership worker = coordinator.startWorker(15_000L)) {
            AtomicInteger isolations = new AtomicInteger();
            worker.setIsolationListener(isolations::incrementAndGet);

            long closed = System.nanoTime();
            coordinator.close();
            await(() -> isolations.get() >= 1, 40_000, "isolation after the worker-side timeout");
            // That timeout is 0.8 * 15,000 ms, counted from the last accepted heartbeat, which can
            // be slightly older than the close.
            Assertions.assertTrue(
                    System.nanoTime() - closed >= TimeUnit.MILLISECONDS.toNanos(11_000L));
            Thread.sleep(500L);
            Assertions.assertEquals(1, isolations.get());
        } finally {
            coordinator.close();
        }
    }

    @Test
    void refusesAMasterOnlyRole() {
        SeaTunnelConfig config =
                controllerConfig(
                        tempDir.resolve("master-only"),
                        ControllerVoter.parse("1@127.0.0.1:" + freePort()));

        IllegalStateException failure =
                Assertions.assertThrows(
                        IllegalStateException.class, () -> QuorumWorkerNode.start(config));

        Assertions.assertTrue(failure.getMessage().contains("master-only"));
    }

    @Test
    void runsAJobSubmittedByAClientOverTheQuorumPlane() throws Exception {
        String raftAddress = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("job");
        SeaTunnelConfig controllerConfig =
                controllerConfig(metadataDirectory, ControllerVoter.parse("1@" + raftAddress));
        controllerConfig
                .getEngineConfig()
                .getClusterConfig()
                .getController()
                .setRpcPort(freePort());

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(controllerConfig);
                SeaTunnelQuorumController.ControllerRpc controllerRpc =
                        SeaTunnelQuorumController.startRpc(controllerConfig, plane)) {
            await(plane.server()::isLeaderReady, 30_000, "ready leader");
            await(
                    controllerRpc.getNode().getCoordinatorService()::isCoordinatorActive,
                    30_000,
                    "active coordinator");

            try (QuorumWorkerNode worker = QuorumWorkerNode.start(workerConfig(controllerConfig))) {
                await(worker::isRunning, 30_000, "running worker");
                await(
                        () -> !plane.coordinator().membership().members().isEmpty(),
                        30_000,
                        "worker registered with the coordinator");

                EngineClientConfig clientConfig = new EngineClientConfig();
                clientConfig.setClusterName("prod");
                clientConfig.setControllers(
                        Collections.singletonList("127.0.0.1:" + controllerRpc.getPort()));
                Common.setDeployMode(DeployMode.CLIENT);
                String jobConfigPath =
                        Paths.get(
                                        getClass()
                                                .getClassLoader()
                                                .getResource("quorum_fake_to_console.conf")
                                                .toURI())
                                .toString();
                JobConfig jobConfig = new JobConfig();
                jobConfig.setName("quorum-fake-to-console");

                try (SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
                    ClientJobProxy proxy =
                            client.createExecutionContext(
                                            jobConfigPath, jobConfig, controllerConfig)
                                    .execute();
                    JobResult result = proxy.waitForJobCompleteV2();
                    Assertions.assertEquals(JobStatus.FINISHED, result.getStatus());
                }
            }
        }
    }

    @Test
    void uploadsAndDistributesAConnectorJarOverTheQuorumPlane() throws Exception {
        String raftAddress = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("connector-jar");
        Path storageDirectory = tempDir.resolve("connector-jar-storage");
        SeaTunnelConfig controllerConfig =
                controllerConfig(metadataDirectory, ControllerVoter.parse("1@" + raftAddress));
        controllerConfig.getEngineConfig().getConnectorJarStorageConfig().setEnable(true);
        controllerConfig
                .getEngineConfig()
                .getConnectorJarStorageConfig()
                .setStoragePath(storageDirectory.toString());

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(controllerConfig);
                SeaTunnelQuorumController.ControllerRpc controllerRpc =
                        SeaTunnelQuorumController.startRpc(controllerConfig, plane)) {
            await(plane.server()::isLeaderReady, 30_000, "ready leader");
            await(
                    controllerRpc.getNode().getCoordinatorService()::isCoordinatorActive,
                    30_000,
                    "active coordinator");
            Assertions.assertNotNull(controllerRpc.getNode().getConnectorPackageService());

            try (QuorumWorkerNode worker = QuorumWorkerNode.start(workerConfig(controllerConfig))) {
                await(worker::isRunning, 30_000, "running worker");
                await(
                        () -> !plane.coordinator().membership().members().isEmpty(),
                        30_000,
                        "worker registered with the coordinator");

                EngineClientConfig clientConfig = new EngineClientConfig();
                clientConfig.setClusterName("prod");
                clientConfig.setControllers(
                        Collections.singletonList("127.0.0.1:" + controllerRpc.getPort()));
                byte[] jarData = "connector-jar-bytes".getBytes(StandardCharsets.UTF_8);
                ConnectorJar connectorJar =
                        ConnectorJar.createConnectorJar(
                                new byte[] {9, 8, 7},
                                ConnectorJarType.CONNECTOR_PLUGIN_JAR,
                                jarData,
                                "demo-plugin.jar");

                try (SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
                    // The upload only returns after the worker handler acknowledged the file, so
                    // a failure to distribute would surface here.
                    ConnectorJarIdentifier identifier =
                            client.getEngineClient().uploadConnectorJar(7L, connectorJar);
                    Assertions.assertNotNull(identifier);
                    Assertions.assertEquals("demo-plugin.jar", identifier.getFileName());
                    Path stored = Paths.get(identifier.getStoragePath());
                    Assertions.assertTrue(Files.exists(stored));
                    Assertions.assertArrayEquals(jarData, Files.readAllBytes(stored));
                }
            }
        }
    }

    /**
     * Runs one job on each control plane and compares the terminal status.
     *
     * <p>The Hazelcast fixture binds port 0 with auto-increment disabled so it does not scan the
     * default 5801-5900 range, and the quorum fixture uses the same real controller and worker as
     * the other tests. Both submissions use the same job description.
     */
    @Test
    @Timeout(240)
    void runsTheSameJobOnBothControlPlanes() throws Exception {
        String jobPath =
                Paths.get(
                                getClass()
                                        .getClassLoader()
                                        .getResource("quorum_fake_to_console.conf")
                                        .toURI())
                        .toString();

        JobStatus hazelcast = runOnHazelcast(jobPath);
        JobStatus quorum = runOnQuorum(jobPath, tempDir.resolve("two-plane-raft"));

        Assertions.assertEquals(JobStatus.FINISHED, hazelcast);
        Assertions.assertEquals(hazelcast, quorum);
    }

    private JobStatus runOnHazelcast(String jobPath) throws Exception {
        String clusterName = "two-plane-" + UUID.randomUUID();
        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl worker = null;
        SeaTunnelConfig masterConfig = hazelcastConfig(clusterName, null);
        try {
            master = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
            Address masterAddress = master.getCluster().getLocalMember().getAddress();
            String masterMember = masterAddress.getHost() + ":" + masterAddress.getPort();
            SeaTunnelConfig workerConfig = hazelcastConfig(clusterName, masterMember);
            // The physical plan places the enumerator and the source/sink group in separate
            // slots; one slot would fail the second request with NoEnoughResourceException.
            workerConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(4);
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig);
            HazelcastInstanceImpl startedMaster = master;
            await(
                    () -> startedMaster.getCluster().getMembers().size() >= 2,
                    60_000,
                    "the Hazelcast worker to join");

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(clusterName);
            clientConfig.getNetworkConfig().addAddress(masterMember);
            Common.setDeployMode(DeployMode.CLIENT);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName("two-plane-hazelcast");

            try (SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
                return client.createExecutionContext(jobPath, jobConfig, masterConfig)
                        .execute()
                        .waitForJobCompleteV2()
                        .getStatus();
            }
        } finally {
            shutdown(worker);
            shutdown(master);
        }
    }

    private JobStatus runOnQuorum(String jobPath, Path metadataDirectory) throws Exception {
        String raftAddress = "127.0.0.1:" + freePort();
        SeaTunnelConfig controllerConfig =
                controllerConfig(metadataDirectory, ControllerVoter.parse("1@" + raftAddress));

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(controllerConfig);
                SeaTunnelQuorumController.ControllerRpc controllerRpc =
                        SeaTunnelQuorumController.startRpc(controllerConfig, plane)) {
            await(plane.server()::isLeaderReady, 30_000, "ready leader");
            await(
                    controllerRpc.getNode().getCoordinatorService()::isCoordinatorActive,
                    30_000,
                    "active coordinator");

            try (QuorumWorkerNode worker = QuorumWorkerNode.start(workerConfig(controllerConfig))) {
                await(
                        () -> !plane.coordinator().membership().members().isEmpty(),
                        30_000,
                        "worker registered with the coordinator");

                EngineClientConfig clientConfig = new EngineClientConfig();
                clientConfig.setClusterName("prod");
                clientConfig.setControllers(
                        Collections.singletonList("127.0.0.1:" + controllerRpc.getPort()));
                Common.setDeployMode(DeployMode.CLIENT);
                JobConfig jobConfig = new JobConfig();
                jobConfig.setName("two-plane-quorum");

                try (SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
                    return client.createExecutionContext(jobPath, jobConfig, controllerConfig)
                            .execute()
                            .waitForJobCompleteV2()
                            .getStatus();
                }
            }
        }
    }

    /**
     * Runs a streaming job until two checkpoints are committed, then cancels it.
     *
     * <p>This is the quorum-plane checkpoint fixture: the controller owns the checkpoint
     * coordinator and the worker reports barriers over the engine transport; the files must land in
     * the configured local-file storage.
     */
    @Test
    @Timeout(240)
    void persistsCheckpointsForAStreamingJobOnTheQuorumPlane() throws Exception {
        Path checkpointRoot = tempDir.resolve("quorum-checkpoints");
        Path metadataDirectory = tempDir.resolve("checkpoint-metadata");
        String raftAddress = "127.0.0.1:" + freePort();
        SeaTunnelConfig controllerConfig =
                controllerConfig(metadataDirectory, ControllerVoter.parse("1@" + raftAddress));
        CheckpointStorageConfig storage = new CheckpointStorageConfig();
        storage.setStorage("localfile");
        Map<String, String> storageOptions = new HashMap<>();
        storageOptions.put("namespace", checkpointRoot.toString());
        storage.setStoragePluginConfig(storageOptions);
        CheckpointConfig checkpointConfig = new CheckpointConfig();
        checkpointConfig.setStorage(storage);
        controllerConfig.getEngineConfig().setCheckpointConfig(checkpointConfig);

        String jobPath =
                Paths.get(
                                getClass()
                                        .getClassLoader()
                                        .getResource("quorum_streaming_fake_to_console.conf")
                                        .toURI())
                        .toString();

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(controllerConfig);
                SeaTunnelQuorumController.ControllerRpc controllerRpc =
                        SeaTunnelQuorumController.startRpc(controllerConfig, plane)) {
            await(plane.server()::isLeaderReady, 30_000, "ready leader");
            await(
                    controllerRpc.getNode().getCoordinatorService()::isCoordinatorActive,
                    30_000,
                    "active coordinator");

            try (QuorumWorkerNode worker = QuorumWorkerNode.start(workerConfig(controllerConfig))) {
                await(
                        () -> !plane.coordinator().membership().members().isEmpty(),
                        30_000,
                        "worker registered with the coordinator");

                EngineClientConfig clientConfig = new EngineClientConfig();
                clientConfig.setClusterName("prod");
                clientConfig.setControllers(
                        Collections.singletonList("127.0.0.1:" + controllerRpc.getPort()));
                Common.setDeployMode(DeployMode.CLIENT);
                JobConfig jobConfig = new JobConfig();
                jobConfig.setName("quorum-streaming-checkpoint");

                try (SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
                    ClientJobProxy proxy =
                            client.createExecutionContext(jobPath, jobConfig, controllerConfig)
                                    .execute();
                    Path jobCheckpoints = checkpointRoot.resolve(Long.toString(proxy.getJobId()));
                    await(
                            () -> checkpointIds(jobCheckpoints).size() >= 2,
                            60_000,
                            "two committed checkpoints");
                    Assertions.assertTrue(
                            Collections.max(checkpointIds(jobCheckpoints)) >= 1L,
                            "The checkpoint sequence must start from a committed checkpoint");

                    proxy.cancelJob();
                    Assertions.assertEquals(
                            JobStatus.CANCELED, proxy.waitForJobCompleteV2().getStatus());
                }
            }
        }
    }

    private static List<Long> checkpointIds(Path directory) {
        if (!Files.isDirectory(directory)) {
            return Collections.emptyList();
        }
        try (java.util.stream.Stream<Path> files = Files.list(directory)) {
            return files.map(path -> path.getFileName().toString())
                    .filter(name -> name.endsWith(".ser"))
                    .map(
                            name ->
                                    Long.parseLong(
                                            name.substring(
                                                    name.lastIndexOf('-') + 1, name.length() - 4)))
                    .collect(java.util.stream.Collectors.toList());
        } catch (IOException e) {
            throw new IllegalStateException("Cannot list checkpoints in " + directory, e);
        }
    }

    private static SeaTunnelConfig hazelcastConfig(String clusterName, String masterMember) {
        SeaTunnelConfig config = new SeaTunnelConfig();
        config.getEngineConfig().setMode(ExecutionMode.CLUSTER);
        config.getEngineConfig().getClusterConfig().setBackend(ClusterBackend.HAZELCAST);
        SeatunnelApplicationConfig.configure(config, clusterName, masterMember, 1);
        config.getHazelcastConfig().getNetworkConfig().setPort(0).setPortAutoIncrement(false);
        config.getHazelcastConfig().setProperty("hazelcast.logging.type", "slf4j");
        return config;
    }

    private static void shutdown(HazelcastInstanceImpl instance) {
        if (instance != null) {
            instance.shutdown();
        }
    }

    /**
     * Membership endpoint that answers with the real {@link WorkerLeaseManager} decisions over the
     * engine transport. Its lease clock stands still until {@link #expireLease()} moves it.
     */
    private final class LeaseCoordinator implements AutoCloseable {

        private final AtomicInteger accepted = new AtomicInteger();
        private final AtomicInteger rejected = new AtomicInteger();
        private final WorkerLeaseManager leases =
                new WorkerLeaseManager(new WorkerLeaseConfig(60_000L, 0.8d, 3, 1_000L), () -> 0L);
        private final int port = freePort();
        private final GrpcRpcServer server;

        private LeaseCoordinator() {
            InMemoryRpcDispatcher registry = new InMemoryRpcDispatcher();
            registry.register(MembershipRpc.REGISTER_WORKER, this::register);
            registry.register(MembershipRpc.WORKER_HEARTBEAT, this::heartbeat);
            server =
                    GrpcRpcServer.builder()
                            .setClusterId("lease-coordinator")
                            .setHost("127.0.0.1")
                            .setPort(port)
                            .setRegistry(registry)
                            .setCoordinatorDirectory(
                                    new StaticCoordinatorDirectory(true, "127.0.0.1:" + port))
                            .build();
        }

        private byte[] register(byte[] payload) {
            MembershipRpc.RegisterWorkerRequest request =
                    MembershipRpc.decodeRegisterWorkerRequest(payload);
            return MembershipRpc.encodeRegisterWorkerResponse(
                    leases.register(
                            request.getWorkerId(),
                            request.getProcessInstanceId(),
                            request.getAddress()));
        }

        private byte[] heartbeat(byte[] payload) {
            MembershipRpc.HeartbeatRequest request = MembershipRpc.decodeHeartbeatRequest(payload);
            WorkerLeaseManager.HeartbeatResult result =
                    leases.heartbeat(
                            request.getWorkerId(),
                            request.getProcessInstanceId(),
                            request.getEpoch());
            (result.isAccepted() ? accepted : rejected).incrementAndGet();
            return MembershipRpc.encodeHeartbeatResponse(result);
        }

        private QuorumWorkerMembership startWorker(long leaseTimeoutMillis) throws Exception {
            SeaTunnelConfig controller =
                    controllerConfig(
                            tempDir.resolve("unused"),
                            ControllerVoter.parse("1@127.0.0.1:" + freePortExcluding(port)));
            controller.getEngineConfig().getClusterConfig().getController().setRpcPort(port);
            SeaTunnelConfig config = workerConfig(controller);
            ClusterWorkerConfig worker = config.getEngineConfig().getClusterConfig().getWorker();
            worker.setHeartbeatIntervalMillis(100L);
            worker.setLeaseTimeoutMillis(leaseTimeoutMillis);
            return QuorumWorkerMembership.start(config, "127.0.0.1:0");
        }

        private void expireLease() {
            long expired = TimeUnit.MILLISECONDS.toNanos(leases.getConfig().fenceTimeoutMillis());
            Assertions.assertEquals(1, leases.expireLeases(expired).size());
        }

        @Override
        public void close() {
            server.close();
        }
    }

    private SeaTunnelConfig controllerConfig(Path metadataDirectory, ControllerVoter voter) {
        return controllerConfig(metadataDirectory, "1", Collections.singletonList(voter));
    }

    private SeaTunnelConfig controllerConfig(
            Path metadataDirectory, String nodeId, List<ControllerVoter> voters) {
        SeaTunnelConfig config = new SeaTunnelConfig();
        EngineConfig engine = config.getEngineConfig();
        engine.setMode(ExecutionMode.CLUSTER);
        engine.setClusterRole(EngineConfig.ClusterRole.MASTER);
        ClusterConfig cluster = engine.getClusterConfig();
        cluster.setBackend(ClusterBackend.RAFT);
        cluster.setName("worker-node-test");
        cluster.setNodeId(nodeId);
        ControllerConfig controller = cluster.getController();
        controller.setVoters(voters);
        controller.setMetadataDirectory(metadataDirectory.toString());
        controller.setRpcPort(freePort());
        return config;
    }

    private SeaTunnelConfig workerConfig(SeaTunnelConfig controllerConfig) {
        SeaTunnelConfig config = new SeaTunnelConfig();
        EngineConfig engine = config.getEngineConfig();
        engine.setMode(ExecutionMode.CLUSTER);
        engine.setClusterRole(EngineConfig.ClusterRole.WORKER);
        ClusterConfig cluster = engine.getClusterConfig();
        cluster.setBackend(ClusterBackend.RAFT);
        cluster.setName(controllerConfig.getEngineConfig().getClusterConfig().getName());
        cluster.setNodeId("worker-1");
        ControllerConfig source =
                controllerConfig.getEngineConfig().getClusterConfig().getController();
        ControllerConfig controller = cluster.getController();
        controller.setVoters(source.getVoters());
        controller.setRpcPort(source.getRpcPort());
        ClusterWorkerConfig worker = cluster.getWorker();
        worker.setHost("127.0.0.1");
        worker.setRpcPort(0);
        return config;
    }

    private static void await(BooleanSupplier condition, long timeoutMillis, String what) {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(100L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for " + what, e);
            }
        }
        throw new IllegalStateException("Timed out waiting for " + what);
    }

    private static Address address(String hostPort) throws Exception {
        int separator = hostPort.lastIndexOf(':');
        return new Address(
                hostPort.substring(0, separator),
                Integer.parseInt(hostPort.substring(separator + 1)));
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException("Cannot allocate a free port", e);
        }
    }

    /**
     * Allocates a port that is not one of the ports already chosen for this test.
     *
     * <p>Ports are released as soon as {@link #freePort()} closes its probe socket, so two calls
     * can return the same number before either is bound.
     */
    private static int freePortExcluding(int... reserved) {
        for (int attempt = 0; attempt < 100; attempt++) {
            int port = freePort();
            boolean taken = false;
            for (int reservedPort : reserved) {
                if (port == reservedPort) {
                    taken = true;
                    break;
                }
            }
            if (!taken) {
                return port;
            }
        }
        throw new IllegalStateException("Cannot allocate a distinct free port");
    }
}
