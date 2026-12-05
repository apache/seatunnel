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

package org.apache.seatunnel.engine.cluster.zookeeper;

import org.apache.seatunnel.engine.cluster.CoordinatorElection;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.RetryOneTime;
import org.apache.curator.test.TestingServer;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.server.auth.DigestAuthenticationProvider;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(60)
class ZooKeeperCoordinatorElectionTest {
    private static final MemberEndpoint FIRST = new MemberEndpoint("first", 7777);
    private static final MemberEndpoint SECOND = new MemberEndpoint("::1", 8888);
    private static final String CLUSTER = "my/cluster";

    @Test
    void workerDoesNotCreateNodesAndStandbyTakesOverExpiredSession() throws Exception {
        try (TestingServer server = new TestingServer();
                CuratorFramework reader = client(server)) {
            reader.start();
            Map<String, String> options =
                    Map.of("connect-string", server.getConnectString(), "acl-mode", "open");
            String path = new ZooKeeperBackendOptions.Settings(options).path(CLUSTER);
            CoordinatorElection.Provider provider = CoordinatorElection.provider("zookeeper");
            try (CoordinatorElection worker = provider.start(CLUSTER, FIRST, false, options)) {
                assertTrue(reader.blockUntilConnected(10, TimeUnit.SECONDS));
                assertNull(reader.checkExists().forPath(path));
                assertFalse(worker.isLocalCoordinator());
                CuratorFramework leaderClient = client(server);
                try (CoordinatorElection first =
                        new ZooKeeperCoordinatorElection(leaderClient, path, FIRST, true, 5000)) {
                    await().atMost(15, TimeUnit.SECONDS)
                            .until(
                                    () ->
                                            first.isLocalCoordinator()
                                                    && FIRST.equals(worker.coordinatorEndpoint()));
                    try (CoordinatorElection second =
                            provider.start(CLUSTER, SECOND, true, options)) {
                        await().atMost(15, TimeUnit.SECONDS)
                                .until(() -> reader.getChildren().forPath(path).size() == 2);
                        ZooKeeper old = leaderClient.getZookeeperClient().getZooKeeper();
                        CountDownLatch acquired = new CountDownLatch(1);
                        try (ZooKeeper takeover =
                                new ZooKeeper(
                                        server.getConnectString(),
                                        5000,
                                        event -> {
                                            if (event.getState()
                                                    == Watcher.Event.KeeperState.SyncConnected) {
                                                acquired.countDown();
                                            }
                                        },
                                        old.getSessionId(),
                                        old.getSessionPasswd())) {
                            assertTrue(acquired.await(10, TimeUnit.SECONDS));
                        }
                        await().atMost(20, TimeUnit.SECONDS)
                                .until(
                                        () ->
                                                !first.isLocalCoordinator()
                                                        && second.isLocalCoordinator()
                                                        && SECOND.equals(
                                                                worker.coordinatorEndpoint()));
                        assertFalse(worker.isLocalCoordinator());
                    }
                }
            }
        }
    }

    @Test
    void suspendsOnConnectionLossAndRecoversAfterReconnect() throws Exception {
        try (TestingServer server = new TestingServer();
                CoordinatorElection first =
                        CoordinatorElection.provider("zookeeper")
                                .start(
                                        CLUSTER,
                                        FIRST,
                                        true,
                                        Map.of(
                                                "connect-string",
                                                server.getConnectString(),
                                                "acl-mode",
                                                "open",
                                                "session-timeout-ms",
                                                "5000"))) {
            await().atMost(15, TimeUnit.SECONDS).until(first::isLocalCoordinator);
            server.stop();
            await().atMost(10, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    !first.isLocalCoordinator()
                                            && first.coordinatorEndpoint() == null);
            server.restart();
            await().atMost(20, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    first.isLocalCoordinator()
                                            && FIRST.equals(first.coordinatorEndpoint()));
        }
    }

    @Test
    void creatorAclLimitsObserverToReads(@TempDir Path work) throws Exception {
        Path owner = Files.writeString(work.resolve("owner"), "coordinator:owner-secret\n");
        Path observer = Files.writeString(work.resolve("reader"), "monitor:reader-secret\n");
        try (TestingServer server = new TestingServer();
                CuratorFramework outsider = client(server)) {
            outsider.start();
            Map<String, String> options =
                    Map.of(
                            "connect-string",
                            server.getConnectString(),
                            "auth-file",
                            owner.toString(),
                            "read-acl",
                            "digest:"
                                    + DigestAuthenticationProvider.generateDigest(
                                            "monitor:reader-secret"));
            String path = new ZooKeeperBackendOptions.Settings(options).path(CLUSTER);
            try (CoordinatorElection first =
                            CoordinatorElection.provider("zookeeper")
                                    .start(CLUSTER, FIRST, true, options);
                    CoordinatorElection worker =
                            CoordinatorElection.provider("zookeeper")
                                    .start(
                                            CLUSTER,
                                            SECOND,
                                            false,
                                            Map.of(
                                                    "connect-string",
                                                    server.getConnectString(),
                                                    "auth-file",
                                                    observer.toString()))) {
                await().atMost(15, TimeUnit.SECONDS)
                        .until(
                                () ->
                                        first.isLocalCoordinator()
                                                && FIRST.equals(worker.coordinatorEndpoint()));
                assertFalse(worker.isLocalCoordinator());
                assertThrows(
                        KeeperException.NoAuthException.class,
                        () -> outsider.getChildren().forPath(path));
                try (CuratorFramework reader =
                        CuratorFrameworkFactory.builder()
                                .connectString(server.getConnectString())
                                .retryPolicy(new RetryOneTime(10))
                                .authorization(
                                        "digest",
                                        "monitor:reader-secret".getBytes(StandardCharsets.UTF_8))
                                .build()) {
                    reader.start();
                    assertEquals(1, reader.getChildren().forPath(path).size());
                    assertThrows(
                            KeeperException.NoAuthException.class,
                            () -> reader.create().forPath(path + "/intruder"));
                }
            }
        }
    }

    @Test
    void validatesExperimentalSettingsWithoutConnecting() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new ZooKeeperBackendOptions.Settings(Map.of()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ZooKeeperBackendOptions.Settings(
                                Map.of(
                                        "connect-string",
                                        "localhost:2181",
                                        "session-timeout-ms",
                                        "0")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ZooKeeperBackendOptions.Settings(
                                Map.of(
                                        "connect-string",
                                        "localhost:2181",
                                        "root-path",
                                        "invalid")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ZooKeeperBackendOptions.Settings(
                                Map.of("connect-string", "localhost:2181", "acl-mode", "other")));
    }

    private static CuratorFramework client(TestingServer server) {
        return CuratorFrameworkFactory.newClient(
                server.getConnectString(), 5000, 5000, new RetryOneTime(100));
    }
}
