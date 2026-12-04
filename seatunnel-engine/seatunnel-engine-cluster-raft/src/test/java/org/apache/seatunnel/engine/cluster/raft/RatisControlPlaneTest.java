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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.Optional;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
