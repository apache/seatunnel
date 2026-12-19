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

import com.hazelcast.cluster.Member;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.awaitility.Awaitility.await;

/** Starts members that report different SeaTunnel versions in one JVM. */
class MemberVersionJoinTest {

    private final List<HazelcastInstanceImpl> instances = new ArrayList<>();

    @AfterEach
    void shutdown() {
        for (HazelcastInstanceImpl instance : instances) {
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

        Assertions.assertThrows(
                IllegalStateException.class, () -> start(clusterName, false, "3.4.0"));
        Assertions.assertThrows(
                IllegalStateException.class, () -> start(clusterName, true, "3.4.0"));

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

        Assertions.assertThrows(
                IllegalStateException.class, () -> start(clusterName, false, "3.4.0"));

        Assertions.assertEquals(2, master.getCluster().getMembers().size());
    }

    @Test
    void testMemberThatReportsNoVersionIsRefused() {
        String clusterName = TestUtils.getClusterName("MemberVersionJoinTest_missing");
        HazelcastInstanceImpl master = start(clusterName, true, "3.2.0");

        Assertions.assertThrows(IllegalStateException.class, () -> start(clusterName, false, null));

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
        Assertions.assertThrows(
                IllegalStateException.class, () -> start(clusterName, false, "3.2.0"));

        Assertions.assertTrue(worker.node.isRunning());
        Assertions.assertEquals(2, standby.getCluster().getMembers().size());
    }

    private HazelcastInstanceImpl start(String clusterName, boolean master, String version) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(clusterName);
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
