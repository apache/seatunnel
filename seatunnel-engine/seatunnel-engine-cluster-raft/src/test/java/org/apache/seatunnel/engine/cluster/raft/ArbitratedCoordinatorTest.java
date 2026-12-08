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
import org.apache.seatunnel.engine.cluster.lease.WorkerLeaseConfig;
import org.apache.seatunnel.engine.cluster.lease.WorkerLeaseManager;
import org.apache.seatunnel.engine.cluster.metadata.JobLifecycleState;
import org.apache.seatunnel.engine.cluster.repository.BlockIdAllocator;
import org.apache.seatunnel.engine.cluster.repository.JobTerminalState;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ArbitratedCoordinatorTest {

    private static final long MILLIS = 1_000_000L;

    @TempDir Path tempDir;

    @Test
    void commitsMembershipJobsCheckpointsAndFences() throws Exception {
        UUID groupId = UUID.randomUUID();
        String address = "127.0.0.1:" + freePort();
        AtomicLong now = new AtomicLong(0L);

        try (RatisMetadataServer server = newServer(groupId, address);
                RatisMetadataClient client = newClient(groupId, address)) {
            await(server::isLeaderReady, 30_000, "single-node Raft leader");
            ArbitratedCoordinator coordinator = newCoordinator(server, client, now);

            WorkerLeaseManager.RegistrationResult registration =
                    coordinator.registerWorker("w1", "process-1", "host-a:5801");
            assertTrue(registration.isAccepted());
            assertTrue(coordinator.heartbeat("w1", "process-1", 1L).isAccepted());
            assertEquals(1L, server.snapshot().getWorkers().get("w1").getWorkerEpoch());

            long jobId = coordinator.submitJob("job", 100, JobLifecycleState.CREATED, "digest");
            assertEquals(BlockIdAllocator.FIRST_ENGINE_ID, jobId);
            assertEquals(
                    JobLifecycleState.CREATED,
                    coordinator.jobRepository().job(jobId).get().getState());

            coordinator.jobRepository().assignSlot("slot-a", jobId, 0);
            coordinator.completeCheckpoint(jobId, 0, 3, 300);
            assertEquals(3L, coordinator.jobRepository().lastCompletedCheckpoint(jobId, 0).get());

            coordinator.completeJob(
                    new JobTerminalState(
                            jobId,
                            JobLifecycleState.FINISHED,
                            400,
                            "vertex",
                            "metrics",
                            Collections.singletonList("slot-a")));
            assertEquals(
                    JobLifecycleState.FINISHED,
                    coordinator.jobRepository().job(jobId).get().getState());
            assertFalse(coordinator.jobRepository().slot("slot-a").isPresent());

            now.addAndGet(61_000L * MILLIS);
            assertEquals(1, coordinator.expireLeases());
            assertTrue(server.snapshot().getWorkers().get("w1").isFenced());
            assertEquals(0, coordinator.expireLeases());
        }
    }

    @Test
    void registersAReplacementProcessWithAHigherEpoch() throws Exception {
        UUID groupId = UUID.randomUUID();
        String address = "127.0.0.1:" + freePort();

        try (RatisMetadataServer server = newServer(groupId, address);
                RatisMetadataClient client = newClient(groupId, address)) {
            await(server::isLeaderReady, 30_000, "single-node Raft leader");
            ArbitratedCoordinator coordinator = newCoordinator(server, client, new AtomicLong(0L));

            coordinator.registerWorker("w1", "process-1", "host-a:5801");
            WorkerLeaseManager.RegistrationResult replacement =
                    coordinator.registerWorker("w1", "process-2", "host-a:5801");

            assertEquals(2L, replacement.getEpoch());
            assertEquals("process-1", replacement.getReplacedProcessInstanceId());
            assertEquals(
                    "process-2", server.snapshot().getWorkers().get("w1").getProcessInstanceId());
            assertFalse(server.snapshot().getWorkers().get("w1").isFenced());
        }
    }

    @Test
    void purgesFinishedJobsThroughOneCommittedRecord() throws Exception {
        UUID groupId = UUID.randomUUID();
        String address = "127.0.0.1:" + freePort();

        try (RatisMetadataServer server = newServer(groupId, address);
                RatisMetadataClient client = newClient(groupId, address)) {
            await(server::isLeaderReady, 30_000, "single-node Raft leader");
            ArbitratedCoordinator coordinator = newCoordinator(server, client, new AtomicLong(0L));

            long older = coordinator.submitJob("older", 100, JobLifecycleState.CREATED, "digest");
            coordinator.completeJob(
                    new JobTerminalState(
                            older,
                            JobLifecycleState.FINISHED,
                            200,
                            "vertex",
                            "metrics",
                            Collections.emptyList()));
            long newer = coordinator.submitJob("newer", 100, JobLifecycleState.CREATED, "digest");
            coordinator.completeJob(
                    new JobTerminalState(
                            newer,
                            JobLifecycleState.FINISHED,
                            500,
                            "vertex",
                            "metrics",
                            Collections.emptyList()));

            assertEquals(1, coordinator.purgeFinishedJobsOlderThan(300, 10));
            assertFalse(server.snapshot().getFinishedJobs().containsKey(older));
            assertTrue(server.snapshot().getFinishedJobs().containsKey(newer));

            coordinator.purgeFinishedJobs(Collections.singletonList(newer));
            assertFalse(server.snapshot().getFinishedJobs().containsKey(newer));

            long running =
                    coordinator.submitJob("running", 100, JobLifecycleState.CREATED, "digest");
            assertThrows(
                    ClusterException.class,
                    () -> coordinator.purgeFinishedJobs(Collections.singletonList(running)));
        }
    }

    private ArbitratedCoordinator newCoordinator(
            RatisMetadataServer server, RatisMetadataClient client, AtomicLong now) {
        return new ArbitratedCoordinator(
                server, client, new WorkerLeaseConfig(60_000L, 0.8d, 2, 1_000L), 100, now::get);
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
