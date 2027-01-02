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
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.hazelcast.cluster.Member;
import com.hazelcast.config.NetworkConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.awaitility.Awaitility.await;

/** Starts members that report different SeaTunnel versions in one JVM. */
class MemberVersionJoinTest {

    private final int firstPort = TestUtils.getAvailablePort(8);
    private final List<HazelcastInstanceImpl> instances = new ArrayList<>();

    @AfterEach
    void shutdown() {
        // A worker that loses the master shuts itself down, and Hazelcast can block when that
        // meets the shutdown from here, so the master goes last.
        for (int i = instances.size() - 1; i >= 0; i--) {
            HazelcastInstanceImpl instance = instances.get(i);
            try {
                if (instance.node.isRunning()) {
                    instance.shutdown();
                }
            } catch (RuntimeException e) {
                // keep shutting down the other members
            }
        }
    }

    @Test
    void testMembersOfNeighbouringMinorVersionsFormACluster() {
        String clusterName = TestUtils.getClusterName("MemberVersionJoinTest_neighbouring");
        HazelcastInstanceImpl master = start(clusterName, true, "3.2.0");
        HazelcastInstanceImpl standby = start(clusterName, true, "3.3.0");
        HazelcastInstanceImpl worker = start(clusterName, false, "3.3.1");

        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> Assertions.assertEquals(3, master.getCluster().getMembers().size()));
        Assertions.assertEquals(
                Set.of("3.2.0", "3.3.0", "3.3.1"),
                reportedVersions(master.getCluster().getMembers()));
        Assertions.assertEquals(
                Set.of("3.2.0", "3.3.0", "3.3.1"),
                reportedVersions(worker.getCluster().getMembers()));
        Assertions.assertTrue(standby.node.isRunning());
    }

    @Test
    void testMemberOfASkippedMinorVersionIsRefused() {
        String clusterName = TestUtils.getClusterName("MemberVersionJoinTest_skipped");
        HazelcastInstanceImpl master = start(clusterName, true, "3.2.0");

        assertRefused(
                master,
                "A member on SeaTunnel 3.4.0 cannot join",
                () -> start(clusterName, false, "3.4.0"));
        assertRefused(
                master,
                "A member on SeaTunnel 3.4.0 cannot join",
                () -> start(clusterName, true, "3.4.0"));

        Assertions.assertEquals(1, master.getCluster().getMembers().size());
        Assertions.assertTrue(master.node.isRunning());
    }

    @Test
    void testMemberThatAddsAThirdMinorVersionIsRefused() {
        String clusterName = TestUtils.getClusterName("MemberVersionJoinTest_third");
        HazelcastInstanceImpl master = start(clusterName, true, "3.3.0");
        start(clusterName, false, "3.2.0");
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> Assertions.assertEquals(2, master.getCluster().getMembers().size()));

        assertRefused(
                master,
                "A member on SeaTunnel 3.4.0 cannot join",
                () -> start(clusterName, false, "3.4.0"));

        Assertions.assertEquals(2, master.getCluster().getMembers().size());
    }

    @Test
    void testMemberThatReportsNoVersionIsRefused() {
        String clusterName = TestUtils.getClusterName("MemberVersionJoinTest_missing");
        HazelcastInstanceImpl master = start(clusterName, true, "3.2.0");

        assertRefused(
                master,
                "does not report its SeaTunnel version",
                () -> start(clusterName, false, null));

        Assertions.assertEquals(1, master.getCluster().getMembers().size());
    }

    @Test
    void testStandbyAppliesTheCheckAfterItBecomesMaster() {
        String clusterName = TestUtils.getClusterName("MemberVersionJoinTest_takeover");
        HazelcastInstanceImpl master = start(clusterName, true, "3.2.0");
        HazelcastInstanceImpl standby = start(clusterName, true, "3.3.0");
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> Assertions.assertEquals(2, standby.getCluster().getMembers().size()));

        master.shutdown();
        // The standby is master slightly before the old master leaves its member list.
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(standby.node.isMaster());
                            Assertions.assertEquals(1, standby.getCluster().getMembers().size());
                        });

        // The old master would have refused 3.4.0 and accepted 3.2.0.
        HazelcastInstanceImpl worker = start(clusterName, false, "3.4.0");
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> Assertions.assertEquals(2, standby.getCluster().getMembers().size()));
        assertRefused(
                standby, "A member on SeaTunnel 3.2.0", () -> start(clusterName, false, "3.2.0"));

        Assertions.assertTrue(worker.node.isRunning());
        Assertions.assertEquals(2, standby.getCluster().getMembers().size());
    }

    @Test
    void testReplacementJoinsAfterAMemberOfAnOlderVersionLeft() throws IOException {
        assertReplacementJoinsAfterAMemberLeft(
                TestUtils.getClusterName("MemberVersionJoinTest_replacement"),
                Collections.emptyMap());
    }

    @Test
    void testReplacementJoinsAfterAMemberLeftWithOtherJoinTiming() throws IOException {
        Map<String, String> joinTiming = new HashMap<>();
        joinTiming.put("hazelcast.wait.seconds.before.join", "2");
        joinTiming.put("hazelcast.max.wait.seconds.before.join", "4");
        assertReplacementJoinsAfterAMemberLeft(
                TestUtils.getClusterName("MemberVersionJoinTest_replacementTiming"), joinTiming);
    }

    private void assertReplacementJoinsAfterAMemberLeft(
            String clusterName, Map<String, String> properties) throws IOException {
        HazelcastInstanceImpl master = start(clusterName, true, "3.3.0", properties);
        HazelcastInstanceImpl oldWorker = start(clusterName, false, "3.2.0", properties);
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> Assertions.assertEquals(2, master.getCluster().getMembers().size()));

        int oldPort = oldWorker.node.getThisAddress().getPort();
        oldWorker.shutdown();
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> Assertions.assertEquals(1, master.getCluster().getMembers().size()));

        // 3.2.0 has left, so 3.3.0 and 3.4.0 are the only versions in the cluster.
        // A replacement usually has another address, as a new pod does. Holding the port of the
        // member that left makes the next member take the following one.
        HazelcastInstanceImpl newWorker;
        try (ServerSocket heldPort = new ServerSocket()) {
            heldPort.bind(new InetSocketAddress(oldPort));
            newWorker = start(clusterName, false, "3.4.0", properties);
        }
        Assertions.assertNotEquals(oldPort, newWorker.node.getThisAddress().getPort());
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> Assertions.assertEquals(2, master.getCluster().getMembers().size()));
        Assertions.assertEquals(
                Set.of("3.3.0", "3.4.0"), reportedVersions(master.getCluster().getMembers()));
        Assertions.assertTrue(newWorker.node.isRunning());

        // The member that is in the cluster now still counts.
        assertRefused(
                master,
                "A member on SeaTunnel 3.2.0",
                () -> start(clusterName, false, "3.2.0", properties));
        Assertions.assertEquals(2, master.getCluster().getMembers().size());
    }

    /**
     * The joining member only learns that it could not start, so the reason is read on the master.
     */
    private static void assertRefused(
            HazelcastInstanceImpl master, String expectedReason, Executable join) {
        NodeExtension extension = (NodeExtension) master.node.getNodeExtension();
        String before = extension.getLastJoinRefusal();
        Assertions.assertThrows(IllegalStateException.class, join);
        String refusal = extension.getLastJoinRefusal();
        Assertions.assertNotNull(refusal);
        Assertions.assertNotSame(before, refusal);
        Assertions.assertTrue(refusal.contains(expectedReason), refusal);
    }

    private HazelcastInstanceImpl start(String clusterName, boolean master, String version) {
        return start(clusterName, master, version, Collections.emptyMap());
    }

    private HazelcastInstanceImpl start(
            String clusterName, boolean master, String version, Map<String, String> properties) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(clusterName);
        NetworkConfig network = config.getHazelcastConfig().getNetworkConfig();
        network.setPort(firstPort).setPortCount(8).setPortAutoIncrement(true);
        network.getJoin()
                .getTcpIpConfig()
                .setMembers(List.of("127.0.0.1:" + firstPort, "127.0.0.1:" + (firstPort + 1)));
        properties.forEach(config.getHazelcastConfig()::setProperty);
        config.getEngineConfig()
                .setClusterRole(
                        master ? EngineConfig.ClusterRole.MASTER : EngineConfig.ClusterRole.WORKER);
        config.getHazelcastConfig().setLiteMember(!master);
        HazelcastInstanceImpl instance =
                SeaTunnelServerStarter.createHazelcastInstance(
                        config, null, new ResourceManagerFactory(), version);
        instances.add(instance);
        return instance;
    }

    private static Set<String> reportedVersions(Set<Member> members) {
        return members.stream()
                .map(member -> member.getAttribute(MemberVersionCheck.VERSION_ATTRIBUTE))
                .collect(Collectors.toSet());
    }
}
