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

package org.apache.seatunnel.engine.cluster.etcd;

import org.apache.seatunnel.engine.cluster.CoordinatorElection;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.config.BackendOptions;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class EtcdCoordinatorElectionTest {
    @TempDir Path directory;

    @Test
    void discoversTheProviderWithoutConnectingAndValidatesSettings() {
        assertEquals(
                "etcd", BackendOptions.resolve(BackendOptions.Role.CLUSTER, "etcd").identifier());
        CoordinatorElection.Provider provider = CoordinatorElection.provider("etcd");
        MemberEndpoint local = new MemberEndpoint("127.0.0.1", 6001);
        assertThrows(
                IllegalArgumentException.class, () -> provider.start("c", local, true, Map.of()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        provider.start(
                                "c",
                                local,
                                true,
                                Map.of("endpoints", "http://user:secret@localhost:2379")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        provider.start(
                                "c",
                                local,
                                true,
                                Map.of(
                                        "endpoints",
                                        "http://localhost:2379",
                                        "auth-token-file",
                                        "/run/token")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        provider.start(
                                "c",
                                local,
                                true,
                                Map.of(
                                        "endpoints",
                                        "http://localhost:2379",
                                        "lease-ttl-seconds",
                                        "0")));
    }

    @Test
    void electsOneOwnerRenewsItsLeaseAndTakesOverAfterLeaseLoss() throws Exception {
        String binary = System.getProperty("etcd.binary", System.getenv("ETCD_BIN"));
        assumeTrue(binary != null && !binary.isBlank(), "Set ETCD_BIN to run against etcd v3");
        assertTrue(Files.isExecutable(Path.of(binary)), "Configured etcd binary is not executable");
        try (Server server = new Server(binary, directory)) {
            server.start();
            String cluster = "cluster/with namespace";
            Map<String, String> options =
                    Map.of("endpoints", server.address.toString(), "lease-ttl-seconds", "5");
            EtcdElectionClient inspector =
                    new EtcdElectionClient(List.of(server.address), cluster, 1500, null);
            CoordinatorElection.Provider provider = CoordinatorElection.provider("etcd");
            try (CoordinatorElection observer =
                    provider.start(cluster, new MemberEndpoint("worker", 4000), false, options)) {
                await().during(Duration.ofSeconds(2))
                        .atMost(Duration.ofSeconds(15))
                        .until(
                                () ->
                                        inspector.leader().isMissingNode()
                                                && observer.coordinatorEndpoint() == null);
                assertFalse(observer.isLocalCoordinator());
                MemberEndpoint a = new MemberEndpoint("a", 4101);
                MemberEndpoint b = new MemberEndpoint("b", 4102);
                try (CoordinatorElection first = provider.start(cluster, a, true, options);
                        CoordinatorElection second = provider.start(cluster, b, true, options)) {
                    await().atMost(Duration.ofSeconds(30))
                            .until(() -> agreed(first, second, observer));
                    String initialLease = inspector.leader().path("lease").asText();
                    await().during(Duration.ofSeconds(6))
                            .atMost(Duration.ofSeconds(20))
                            .until(
                                    () ->
                                            agreed(first, second, observer)
                                                    && initialLease.equals(
                                                            inspector
                                                                    .leader()
                                                                    .path("lease")
                                                                    .asText()));
                    inspector.revoke(initialLease);
                    await().atMost(Duration.ofSeconds(30))
                            .until(
                                    () ->
                                            agreed(first, second, observer)
                                                    && !inspector.leader().isMissingNode()
                                                    && !initialLease.equals(
                                                            inspector
                                                                    .leader()
                                                                    .path("lease")
                                                                    .asText()));
                    boolean firstWon = first.isLocalCoordinator();
                    CoordinatorElection lost = firstWon ? first : second;
                    CoordinatorElection remaining = firstWon ? second : first;
                    MemberEndpoint successor = firstWon ? b : a;
                    // The owner cannot relinquish its lease while the store is down.
                    server.stop();
                    await().atMost(Duration.ofSeconds(15))
                            .until(
                                    () ->
                                            observer.coordinatorEndpoint() == null
                                                    && !first.isLocalCoordinator()
                                                    && !second.isLocalCoordinator());
                    lost.close();
                    assertNull(lost.coordinatorEndpoint());
                    server.start();
                    await().atMost(Duration.ofSeconds(35))
                            .until(
                                    () ->
                                            remaining.isLocalCoordinator()
                                                    && successor.equals(
                                                            observer.coordinatorEndpoint()));
                    remaining.close();
                    await().atMost(Duration.ofSeconds(10))
                            .until(
                                    () ->
                                            inspector.leader().isMissingNode()
                                                    && observer.coordinatorEndpoint() == null);
                }
            }
        }
    }

    private static boolean agreed(
            CoordinatorElection first, CoordinatorElection second, CoordinatorElection worker) {
        MemberEndpoint observed = worker.coordinatorEndpoint();
        return first.isLocalCoordinator() != second.isLocalCoordinator()
                && observed != null
                && observed.equals(first.coordinatorEndpoint())
                && observed.equals(second.coordinatorEndpoint())
                && !worker.isLocalCoordinator();
    }

    private static final class Server implements AutoCloseable {
        private final String binary;
        private final Path directory;
        private final URI address;
        private final String peer;
        private Process process;

        private Server(String binary, Path directory) throws IOException {
            this.binary = binary;
            this.directory = directory;
            InetAddress loopback = InetAddress.getByName("127.0.0.1");
            try (ServerSocket client = new ServerSocket(0, 1, loopback);
                    ServerSocket peerSocket = new ServerSocket(0, 1, loopback)) {
                address = URI.create("http://127.0.0.1:" + client.getLocalPort());
                peer = "http://127.0.0.1:" + peerSocket.getLocalPort();
            }
        }

        private void start() throws IOException {
            process =
                    new ProcessBuilder(
                                    binary,
                                    "--name",
                                    "election-test",
                                    "--data-dir",
                                    directory.resolve("data").toString(),
                                    "--listen-client-urls",
                                    address.toString(),
                                    "--advertise-client-urls",
                                    address.toString(),
                                    "--listen-peer-urls",
                                    peer,
                                    "--initial-advertise-peer-urls",
                                    peer,
                                    "--initial-cluster",
                                    "election-test=" + peer)
                            .redirectErrorStream(true)
                            .redirectOutput(
                                    ProcessBuilder.Redirect.appendTo(
                                            directory.resolve("etcd.log").toFile()))
                            .start();
            EtcdElectionClient probe =
                    new EtcdElectionClient(List.of(address), "readiness", 1000, null);
            await().atMost(Duration.ofSeconds(20))
                    .until(
                            () -> {
                                if (!process.isAlive()) {
                                    throw new AssertionError(
                                            "etcd terminated: "
                                                    + Files.readString(
                                                            directory.resolve("etcd.log")));
                                }
                                try {
                                    probe.leader();
                                    return true;
                                } catch (IOException starting) {
                                    return false;
                                }
                            });
        }

        private void stop() throws InterruptedException {
            if (process != null) {
                process.destroy();
                if (!process.waitFor(5, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                    assertTrue(process.waitFor(5, TimeUnit.SECONDS));
                }
                process = null;
            }
        }

        @Override
        public void close() throws InterruptedException {
            stop();
        }
    }
}
