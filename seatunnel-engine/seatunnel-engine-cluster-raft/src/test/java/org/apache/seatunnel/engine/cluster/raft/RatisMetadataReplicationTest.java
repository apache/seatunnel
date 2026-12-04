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

package org.apache.seatunnel.engine.cluster.raft;

import org.apache.seatunnel.engine.cluster.exception.ClusterException;
import org.apache.seatunnel.engine.cluster.metadata.JobLifecycleState;
import org.apache.seatunnel.engine.cluster.metadata.MetadataCodec;
import org.apache.seatunnel.engine.cluster.metadata.MetadataDirectoryFormat;
import org.apache.seatunnel.engine.cluster.metadata.MetadataRecords;
import org.apache.seatunnel.engine.cluster.metadata.MetadataSnapshot;
import org.apache.seatunnel.engine.cluster.metadata.MetadataStateMachine;
import org.apache.seatunnel.engine.cluster.repository.JobSubmission;
import org.apache.seatunnel.engine.cluster.repository.JobTerminalState;
import org.apache.seatunnel.engine.cluster.repository.StateMachineJobMetadataRepository;

import org.apache.ratis.statemachine.SnapshotInfo;
import org.apache.ratis.statemachine.impl.SingleFileSnapshotInfo;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RatisMetadataReplicationTest {

    @TempDir Path tempDir;

    @Test
    void commitsBatchesAndServesThemFromTheLocalMirror() throws Exception {
        UUID groupId = UUID.randomUUID();
        int port = freePort();
        String address = "127.0.0.1:" + port;

        try (RatisMetadataServer server = newServer(groupId, address);
                RatisMetadataClient client = newClient(groupId, address)) {
            await(server::isLeaderReady, 30_000, "single-node Raft leader");

            RatisMetadataClient.MetadataCommit commit =
                    client.submit(
                            Arrays.asList(
                                    new MetadataRecords.JobSubmitted(
                                            1, "job", 100, JobLifecycleState.CREATED, "digest"),
                                    new MetadataRecords.JobStateChanged(
                                            1, JobLifecycleState.RUNNING, 200),
                                    new MetadataRecords.SlotAssigned("slot-a", 1, 0)));
            assertTrue(commit.getLogIndex() >= 1);

            await(
                    () -> server.snapshot().getJobs().containsKey(1L),
                    10_000,
                    "metadata applied to the local mirror");
            assertEquals(JobLifecycleState.RUNNING, server.snapshot().getJobs().get(1L).getState());
            assertTrue(server.snapshot().getSlots().containsKey("slot-a"));
        }
    }

    @Test
    void rejectsAnInvalidBatchWithoutPartiallyApplyingIt() throws Exception {
        UUID groupId = UUID.randomUUID();
        int port = freePort();
        String address = "127.0.0.1:" + port;

        try (RatisMetadataServer server = newServer(groupId, address);
                RatisMetadataClient client = newClient(groupId, address)) {
            await(server::isLeaderReady, 30_000, "single-node Raft leader");

            assertThrows(
                    ClusterException.class,
                    () ->
                            client.submit(
                                    Arrays.asList(
                                            new MetadataRecords.JobSubmitted(
                                                    1,
                                                    "job",
                                                    100,
                                                    JobLifecycleState.CREATED,
                                                    "digest"),
                                            new MetadataRecords.JobStateChanged(
                                                    2, JobLifecycleState.RUNNING, 200))));

            assertTrue(server.snapshot().getJobs().isEmpty());
        }
    }

    @Test
    void writesAndReloadsASnapshot() throws Exception {
        UUID groupId = UUID.randomUUID();
        int port = freePort();
        String address = "127.0.0.1:" + port;

        try (RatisMetadataServer server = newServer(groupId, address);
                RatisMetadataClient client = newClient(groupId, address)) {
            await(server::isLeaderReady, 30_000, "single-node Raft leader");
            client.submit(
                    Arrays.asList(
                            new MetadataRecords.JobSubmitted(
                                    7, "snapshot-job", 100, JobLifecycleState.CREATED, "digest"),
                            new MetadataRecords.JobStateChanged(7, JobLifecycleState.RUNNING, 200),
                            new MetadataRecords.WorkerRegistered(
                                    "w1", "process-1", 1, "host-a:5801")));
            await(() -> server.snapshot().getJobs().containsKey(7L), 10_000, "state applied");

            long snapshotIndex = server.takeSnapshot();
            assertTrue(snapshotIndex >= 1);

            SnapshotInfo info = server.getStateMachine().getLatestSnapshot();
            assertTrue(info instanceof SingleFileSnapshotInfo);
            Path snapshotFile = ((SingleFileSnapshotInfo) info).getFile().getPath();
            assertTrue(Files.exists(snapshotFile));

            MetadataSnapshot decoded =
                    MetadataCodec.decodeSnapshot(Files.readAllBytes(snapshotFile));
            assertEquals(server.snapshot().getJobs(), decoded.getJobs());
            assertEquals(server.snapshot().getWorkers(), decoded.getWorkers());

            MetadataStateMachine restored = new MetadataStateMachine();
            restored.restore(decoded);
            assertEquals(JobLifecycleState.RUNNING, restored.job(7).get().getState());
        }
    }

    @Test
    void repositoryTransitionsCommitThroughRaft() throws Exception {
        UUID groupId = UUID.randomUUID();
        int port = freePort();
        String address = "127.0.0.1:" + port;

        try (RatisMetadataServer server = newServer(groupId, address);
                RatisMetadataClient client = newClient(groupId, address)) {
            await(server::isLeaderReady, 30_000, "single-node Raft leader");
            StateMachineJobMetadataRepository repository =
                    new StateMachineJobMetadataRepository(
                            server.getStateMachine().getMetadata(),
                            new RaftMetadataCommitter(client, server.getStateMachine()));

            repository.commitJobSubmission(
                    new JobSubmission(9, "repo-job", 100, JobLifecycleState.CREATED, "digest"));
            assertEquals(JobLifecycleState.CREATED, repository.job(9).get().getState());

            repository.assignSlot("slot-x", 9, 0);
            repository.commitJobTerminalState(
                    new JobTerminalState(
                            9,
                            JobLifecycleState.FINISHED,
                            300,
                            "vertex",
                            "metrics",
                            Collections.singletonList("slot-x")));

            assertEquals(JobLifecycleState.FINISHED, repository.job(9).get().getState());
            assertEquals(1, server.snapshot().getFinishedJobs().size());
            assertFalse(repository.slot("slot-x").isPresent());
            assertTrue(repository.runningJobs().isEmpty());
        }
    }

    @Test
    void exposesTheLeaderAsTheCoordinatorDirectory() throws Exception {
        UUID groupId = UUID.randomUUID();
        int port = freePort();
        String address = "127.0.0.1:" + port;

        try (RatisMetadataServer server = newServer(groupId, address)) {
            await(server::isLeaderReady, 30_000, "single-node Raft leader");
            RatisCoordinatorDirectory directory = new RatisCoordinatorDirectory(server);

            assertTrue(directory.isCoordinator());
            assertEquals(Optional.of(address), directory.coordinatorAddress());
            assertEquals(server.getCurrentTerm(), directory.generation());
        }
    }

    @Test
    void refusesADirectoryFormattedForAnotherCluster() throws Exception {
        Path metadataDirectory = tempDir.resolve("prod-metadata");
        MetadataDirectoryFormat.initialize(metadataDirectory, "prod");
        String address = "127.0.0.1:" + freePort();

        ClusterException error =
                assertThrows(
                        ClusterException.class,
                        () ->
                                RatisMetadataServer.newBuilder()
                                        .setServerId("n1")
                                        .setGroupId(UUID.randomUUID())
                                        .setStorageDirectory(metadataDirectory.toFile())
                                        .setClusterName("staging")
                                        .addPeer("n1", address)
                                        .start());

        assertTrue(error.getMessage().contains("belongs to cluster 'prod'"));
        assertEquals(
                "prod", MetadataDirectoryFormat.readClusterName(metadataDirectory).orElse(null));
    }

    @Test
    void recordsTheClusterNameAndRestartsOnTheSameDirectory() throws Exception {
        Path metadataDirectory = tempDir.resolve("metadata");
        UUID groupId = UUID.randomUUID();
        String address = "127.0.0.1:" + freePort();

        try (RatisMetadataServer server =
                RatisMetadataServer.newBuilder()
                        .setServerId("n1")
                        .setGroupId(groupId)
                        .setStorageDirectory(metadataDirectory.toFile())
                        .setClusterName("prod")
                        .addPeer("n1", address)
                        .start()) {
            await(server::isLeaderReady, 30_000, "first start");
            assertEquals(
                    "prod",
                    MetadataDirectoryFormat.readClusterName(metadataDirectory).orElse(null));
            assertTrue(MetadataDirectoryFormat.readClusterId(metadataDirectory).isPresent());
        }

        try (RatisMetadataServer restarted =
                RatisMetadataServer.newBuilder()
                        .setServerId("n1")
                        .setGroupId(groupId)
                        .setStorageDirectory(metadataDirectory.toFile())
                        .setClusterName("prod")
                        .addPeer("n1", address)
                        .start()) {
            await(restarted::isLeaderReady, 30_000, "restart on the same storage");
            assertTrue(restarted.snapshot().getJobs().isEmpty());
        }
    }

    @Test
    void usesTheRecordedClusterIdAsTheRaftGroupId() throws Exception {
        Path metadataDirectory = tempDir.resolve("identity");
        String address = "127.0.0.1:" + freePort();

        UUID recordedId;
        try (RatisMetadataServer server =
                RatisMetadataServer.newBuilder()
                        .setServerId("n1")
                        .setStorageDirectory(metadataDirectory.toFile())
                        .setClusterName("prod")
                        .addPeer("n1", address)
                        .start()) {
            await(server::isLeaderReady, 30_000, "first start");
            recordedId =
                    UUID.fromString(
                            MetadataDirectoryFormat.readClusterId(metadataDirectory).orElseThrow());
            assertEquals(recordedId, server.getGroupId().getUuid());

            try (RatisMetadataClient client = newClient(recordedId, address)) {
                client.submit(
                        Arrays.asList(
                                new MetadataRecords.JobSubmitted(
                                        5, "identity-job", 100, JobLifecycleState.CREATED, "d"),
                                new MetadataRecords.JobStateChanged(
                                        5, JobLifecycleState.RUNNING, 200)));
                await(
                        () -> server.snapshot().getJobs().containsKey(5L),
                        10_000,
                        "batch committed through the derived group id");
            }
        }

        try (RatisMetadataServer restarted =
                RatisMetadataServer.newBuilder()
                        .setServerId("n1")
                        .setStorageDirectory(metadataDirectory.toFile())
                        .setClusterName("prod")
                        .addPeer("n1", address)
                        .start()) {
            await(restarted::isLeaderReady, 30_000, "restart on the recorded group id");
            assertEquals(recordedId, restarted.getGroupId().getUuid());
            await(
                    () -> restarted.snapshot().getJobs().containsKey(5L),
                    10_000,
                    "existing log recovered under the same group id");
        }
    }

    @Test
    void refusesASecondControllerOnTheSameMetadataDirectory() throws Exception {
        Path metadataDirectory = tempDir.resolve("locked");
        String address = "127.0.0.1:" + freePort();

        try (RatisMetadataServer server =
                RatisMetadataServer.newBuilder()
                        .setServerId("n1")
                        .setStorageDirectory(metadataDirectory.toFile())
                        .setClusterName("prod")
                        .addPeer("n1", address)
                        .start()) {
            await(server::isLeaderReady, 30_000, "first controller");

            String secondAddress = "127.0.0.1:" + freePort();
            ClusterException error =
                    assertThrows(
                            ClusterException.class,
                            () ->
                                    RatisMetadataServer.newBuilder()
                                            .setServerId("n1")
                                            .setStorageDirectory(metadataDirectory.toFile())
                                            .setClusterName("prod")
                                            .addPeer("n1", secondAddress)
                                            .start());
            assertTrue(error.getMessage().contains("already in use"));
        }

        try (RatisMetadataServer restarted =
                RatisMetadataServer.newBuilder()
                        .setServerId("n1")
                        .setStorageDirectory(metadataDirectory.toFile())
                        .setClusterName("prod")
                        .addPeer("n1", address)
                        .start()) {
            await(restarted::isLeaderReady, 30_000, "restart after the lock is released");
        }
    }

    private RatisMetadataServer newServer(UUID groupId, String address) throws IOException {
        return RatisMetadataServer.newBuilder()
                .setServerId("n1")
                .setGroupId(groupId)
                .setStorageDirectory(tempDir.toFile())
                .addPeer("n1", address)
                .start();
    }

    private static RatisMetadataClient newClient(UUID groupId, String address) {
        return RatisMetadataClient.newBuilder().setGroupId(groupId).addPeer("n1", address).build();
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

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
