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

import org.apache.seatunnel.engine.cluster.lease.WorkerLeaseConfig;
import org.apache.seatunnel.engine.cluster.metadata.MetadataDirectoryFormat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RatisControlPlaneTest {

    @TempDir Path tempDir;

    @Test
    void fencesAWorkerWhoseLeaseExpiresWithoutABeat() throws Exception {
        Path metadataDirectory = tempDir.resolve("quorum");
        String address = "127.0.0.1:" + freePort();

        try (RatisControlPlane plane =
                RatisControlPlane.newBuilder()
                        .setServerId("n1")
                        .setMetadataDirectory(metadataDirectory.toFile())
                        .setClusterName("prod")
                        .addPeer("n1", address)
                        .setLeaseConfig(new WorkerLeaseConfig(400L, 0.8d, 2, 50L))
                        .setLeaseExpiryIntervalMillis(50L)
                        .start()) {
            await(plane::isCoordinator, 30_000, "ready coordinator");

            plane.coordinator().registerWorker("w1", "process-1", "host-a:5801");
            assertFalse(plane.server().snapshot().getWorkers().get("w1").isFenced());

            await(
                    () -> plane.server().snapshot().getWorkers().get("w1").isFenced(),
                    10_000,
                    "lease expiry loop fenced the worker");
            assertTrue(plane.server().snapshot().getWorkers().get("w1").isFenced());
        }
    }

    @Test
    void releasesTheMetadataDirectoryOnClose() throws Exception {
        Path metadataDirectory = tempDir.resolve("restart");
        String address = "127.0.0.1:" + freePort();

        try (RatisControlPlane first =
                RatisControlPlane.newBuilder()
                        .setServerId("n1")
                        .setMetadataDirectory(metadataDirectory.toFile())
                        .setClusterName("prod")
                        .addPeer("n1", address)
                        .setLeaseExpiryIntervalMillis(100L)
                        .start()) {
            await(first::isCoordinator, 30_000, "first controller");
        }

        try (RatisControlPlane restarted =
                RatisControlPlane.newBuilder()
                        .setServerId("n1")
                        .setMetadataDirectory(metadataDirectory.toFile())
                        .setClusterName("prod")
                        .addPeer("n1", address)
                        .setLeaseExpiryIntervalMillis(100L)
                        .start()) {
            await(restarted::isCoordinator, 30_000, "restart after close");
        }
    }

    @Test
    void reportsTheLeaderTermAndReplicaCommitPositions() throws Exception {
        Path metadataDirectory = tempDir.resolve("status");
        String address = "127.0.0.1:" + freePort();

        try (RatisControlPlane plane =
                RatisControlPlane.newBuilder()
                        .setServerId("n1")
                        .setMetadataDirectory(metadataDirectory.toFile())
                        .setClusterName("prod")
                        .addPeer("n1", address)
                        .setLeaseExpiryIntervalMillis(100L)
                        .start()) {
            await(plane::isCoordinator, 30_000, "ready coordinator");

            QuorumStatus status = plane.client().readStatus();
            assertEquals(Optional.of("n1"), status.getLeaderId());
            assertTrue(status.getTerm() >= 1L);
            assertEquals(1, status.getReplicas().size());
            QuorumStatus.Replica replica = status.getReplicas().get(0);
            assertEquals("n1", replica.getId());
            assertEquals(address, replica.getAddress());
            assertEquals(QuorumStatus.Role.LEADER, replica.getRole());
            assertEquals(0L, replica.getLag());
        }
    }

    @Test
    void refusesInvalidMembershipChangesOnASingleController() throws Exception {
        Path metadataDirectory = tempDir.resolve("membership-guard");
        String address = "127.0.0.1:" + freePort();

        try (RatisControlPlane plane =
                startPlane(metadataDirectory, "n1", Collections.singletonMap("n1", address))) {
            await(plane::isCoordinator, 30_000, "ready coordinator");

            assertThrows(IllegalArgumentException.class, () -> plane.client().removePeer("n1"));
            assertThrows(IllegalArgumentException.class, () -> plane.client().removePeer("n9"));
            assertThrows(
                    IllegalArgumentException.class, () -> plane.client().addPeer("n1", address));
        }
    }

    @Test
    void addsAndRemovesAControllerThroughTheCommittedConfiguration() throws Exception {
        String clusterId = UUID.randomUUID().toString();
        Map<String, String> three = new LinkedHashMap<>();
        for (int i = 1; i <= 3; i++) {
            three.put("n" + i, "127.0.0.1:" + freePort());
        }

        List<RatisControlPlane> planes = new ArrayList<>();
        RatisControlPlane fourth = null;
        try {
            for (int i = 1; i <= 3; i++) {
                Path directory = tempDir.resolve("n" + i);
                MetadataDirectoryFormat.initialize(directory, "prod", clusterId);
                planes.add(startPlane(directory, "n" + i, three));
            }
            RatisControlPlane leader = awaitLeader(planes);

            String fourthAddress = "127.0.0.1:" + freePort();
            Map<String, String> four = new LinkedHashMap<>(three);
            four.put("n4", fourthAddress);
            Path fourthDirectory = tempDir.resolve("n4");
            MetadataDirectoryFormat.initialize(fourthDirectory, "prod", clusterId);
            fourth = startPlane(fourthDirectory, "n4", four);

            QuorumStatus added = leader.client().addPeer("n4", fourthAddress);
            assertEquals(4, added.getReplicas().size());
            assertTrue(ids(added).contains("n4"));

            RatisControlPlane currentLeader = awaitLeader(planes);
            currentLeader.coordinator().registerWorker("w1", "process-1", "host-a:5801");
            assertNotNull(currentLeader.server().snapshot().getWorkers().get("w1"));

            QuorumStatus removed = currentLeader.client().removePeer("n4");
            assertEquals(3, removed.getReplicas().size());
            assertFalse(ids(removed).contains("n4"));
        } finally {
            if (fourth != null) {
                fourth.close();
            }
            for (RatisControlPlane plane : planes) {
                plane.close();
            }
        }
    }

    @Test
    void electsANewCoordinatorAfterTheLeaderStops() throws Exception {
        String clusterId = UUID.randomUUID().toString();
        Map<String, String> three = new LinkedHashMap<>();
        for (int i = 1; i <= 3; i++) {
            three.put("n" + i, "127.0.0.1:" + freePort());
        }

        List<RatisControlPlane> planes = new ArrayList<>();
        try {
            for (int i = 1; i <= 3; i++) {
                Path directory = tempDir.resolve("failover-n" + i);
                MetadataDirectoryFormat.initialize(directory, "prod", clusterId);
                planes.add(startPlane(directory, "n" + i, three));
            }
            RatisControlPlane leader = awaitLeader(planes);

            // A graceful stop is the strongest partition the metadata group can observe: the
            // remaining two voters must elect a replacement and keep committing.
            leader.close();
            planes.remove(leader);

            RatisControlPlane replacement = awaitLeader(planes);
            assertNotSame(leader, replacement);
            assertTrue(replacement.server().isLeaderReady());
            replacement
                    .coordinator()
                    .registerWorker("w-after-failover", "process-after", "host-a:5801");
            assertNotNull(replacement.server().snapshot().getWorkers().get("w-after-failover"));
        } finally {
            for (RatisControlPlane plane : planes) {
                plane.close();
            }
        }
    }

    private static RatisControlPlane startPlane(
            Path metadataDirectory, String serverId, Map<String, String> peers) throws IOException {
        RatisControlPlane.Builder builder =
                RatisControlPlane.newBuilder()
                        .setServerId(serverId)
                        .setMetadataDirectory(metadataDirectory.toFile())
                        .setClusterName("prod")
                        .setLeaseExpiryIntervalMillis(100L);
        for (Map.Entry<String, String> peer : peers.entrySet()) {
            builder.addPeer(peer.getKey(), peer.getValue());
        }
        return builder.start();
    }

    private static RatisControlPlane awaitLeader(List<RatisControlPlane> planes) {
        long deadline = System.nanoTime() + 60_000L * 1_000_000L;
        while (System.nanoTime() < deadline) {
            for (RatisControlPlane plane : planes) {
                if (plane.isCoordinator()) {
                    return plane;
                }
            }
            sleep();
        }
        throw new IllegalStateException("Timed out waiting for a leader among " + planes.size());
    }

    private static Set<String> ids(QuorumStatus status) {
        return status.getReplicas().stream()
                .map(QuorumStatus.Replica::getId)
                .collect(Collectors.toSet());
    }

    private static void sleep() {
        try {
            Thread.sleep(100L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for a leader", e);
        }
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
