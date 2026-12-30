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

package org.apache.seatunnel.engine.server.joiner;

import org.apache.seatunnel.engine.server.TestUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.config.Config;
import com.hazelcast.config.TcpIpConfig;
import com.hazelcast.instance.impl.DefaultNodeContext;
import com.hazelcast.instance.impl.HazelcastInstanceFactory;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.instance.impl.HazelcastInstanceProxy;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.internal.cluster.Joiner;
import com.hazelcast.internal.cluster.impl.ClusterServiceImpl;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Function;
import java.util.stream.Collectors;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;

/**
 * Verifies the lite-member (worker) join behavior of {@link LiteNodeDropOutTcpIpJoiner}.
 *
 * <p>A worker is a Hazelcast lite member and therefore can never assume the master role. The
 * regression being guarded here is: when a worker starts before the master, connecting to the
 * candidate master addresses fails and they are temporarily blacklisted. Without the retry fix the
 * worker would never retry those addresses and would deadlock until {@code
 * hazelcast.max.join.seconds} elapses.
 */
class LiteNodeDropOutTcpIpJoinerTest {

    private static final String HOST = "127.0.0.1";

    private static Config newConfig(String clusterName, int port, String... members) {
        Config config = new Config();
        config.setClusterName(clusterName);
        config.getNetworkConfig().setPort(port);
        config.getNetworkConfig().setPortAutoIncrement(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        TcpIpConfig tcpIpConfig = config.getNetworkConfig().getJoin().getTcpIpConfig();
        tcpIpConfig.setEnabled(true);
        // Keep the connection timeout small so that a failed connection attempt against a
        // not-yet-started master is detected and blacklisted quickly, making the test
        // deterministic.
        tcpIpConfig.setConnectionTimeoutSeconds(1);
        tcpIpConfig.setMembers(Arrays.asList(members));
        return config;
    }

    private static HazelcastInstanceImpl startNode(Config config, CountDownLatch blacklistLatch) {
        String instanceName = HazelcastInstanceFactory.createInstanceName(config);
        HazelcastInstanceProxy proxy =
                (HazelcastInstanceProxy)
                        HazelcastInstanceFactory.newHazelcastInstance(
                                config,
                                instanceName,
                                new LiteNodeDropOutJoinerContext(blacklistLatch));
        return proxy.getOriginal();
    }

    /**
     * A worker (lite member) starts before the master. The worker initially fails to connect to the
     * not-yet-started master and temporarily blacklists its address, then retries. Once the master
     * is started (before the join timeout), the worker must join the cluster and must never become
     * master itself.
     *
     * <p>The test starts the master only after the worker has been observed to blacklist the master
     * address (signaled via a latch), guaranteeing the temporary-blacklist retry path is exercised
     * rather than a plain first-attempt join.
     */
    @Test
    void workerStartedBeforeMasterShouldEventuallyJoin() throws Exception {
        String clusterName = TestUtils.getClusterName("LiteNodeDropOutTcpIpJoinerTest_workerJoin");
        int masterPort = TestUtils.getAvailablePort();
        int workerPort = TestUtils.getAvailablePort();

        Config workerConfig = newConfig(clusterName, workerPort, HOST + ":" + masterPort);
        workerConfig.setLiteMember(true);
        // Generous join window; the worker is expected to join well before this expires.
        workerConfig.setProperty("hazelcast.max.join.seconds", "60");

        // Fires once the worker has actually blacklisted the not-yet-started master address.
        CountDownLatch blacklistLatch = new CountDownLatch(1);

        AtomicReference<HazelcastInstanceImpl> workerRef = new AtomicReference<>();
        AtomicReference<Throwable> workerError = new AtomicReference<>();
        Thread workerThread =
                new Thread(
                        () -> {
                            try {
                                workerRef.set(startNode(workerConfig, blacklistLatch));
                            } catch (Throwable t) {
                                workerError.set(t);
                            }
                        },
                        "test-worker-started-before-master");
        workerThread.start();

        HazelcastInstanceImpl master = null;
        try {
            // Wait until the worker has provably blacklisted the not-yet-started master address.
            Assertions.assertTrue(
                    blacklistLatch.await(30, SECONDS),
                    "worker should have blacklisted the not-yet-started master address");

            Config masterConfig = newConfig(clusterName, masterPort);
            master = startNode(masterConfig, null);

            workerThread.join(SECONDS.toMillis(60));
            Assertions.assertFalse(workerThread.isAlive(), "worker should have finished joining");
            Assertions.assertNull(workerError.get(), "worker should not fail to start");

            HazelcastInstanceImpl worker = workerRef.get();
            Assertions.assertNotNull(worker);
            Assertions.assertTrue(worker.node.getClusterService().isJoined());
            Assertions.assertFalse(worker.node.isMaster(), "a worker must never become master");
            Assertions.assertTrue(master.node.isMaster());
        } finally {
            workerThread.interrupt();
            try {
                workerThread.join(SECONDS.toMillis(5));
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            if (workerRef.get() != null) {
                workerRef.get().shutdown();
            }
            if (master != null) {
                master.shutdown();
            }
            // Force-stop any still-starting worker node (e.g. when a timeout assertion failed
            // before workerRef was set) so it cannot leak into later tests in the same JVM.
            HazelcastInstanceFactory.shutdownAll();
        }
    }

    /**
     * A worker (lite member) with no master available must time out and must never assume the
     * master role. If the worker incorrectly self-elected, {@code startNode} would return
     * successfully instead of throwing.
     */
    @Test
    void workerWithoutMasterShouldTimeoutAndNeverBecomeMaster() {
        String clusterName =
                TestUtils.getClusterName("LiteNodeDropOutTcpIpJoinerTest_workerTimeout");
        int masterPort = TestUtils.getAvailablePort(); // never started
        int workerPort = TestUtils.getAvailablePort();

        Config workerConfig = newConfig(clusterName, workerPort, HOST + ":" + masterPort);
        workerConfig.setLiteMember(true);
        workerConfig.setProperty("hazelcast.max.join.seconds", "5");

        Assertions.assertThrows(IllegalStateException.class, () -> startNode(workerConfig, null));
    }

    /**
     * The non-lite member path must remain unchanged. A non-lite member whose candidate addresses
     * are all blacklisted (for example, a dead target address) must still assume the master role
     * instead of entering the lite-member retry loop.
     */
    @Test
    void nonLiteMemberShouldAssumeMasterWhenAllAddressesBlacklisted() {
        String clusterName =
                TestUtils.getClusterName("LiteNodeDropOutTcpIpJoinerTest_nonLiteSelfElect");
        int deadTargetPort = TestUtils.getAvailablePort(); // never started
        int memberPort = TestUtils.getAvailablePort();

        Config config = newConfig(clusterName, memberPort, HOST + ":" + deadTargetPort);
        config.setProperty("hazelcast.max.join.seconds", "30");

        HazelcastInstanceImpl instance = startNode(config, null);
        try {
            Assertions.assertTrue(instance.node.getClusterService().isJoined());
            Assertions.assertTrue(instance.node.isMaster());
        } finally {
            instance.shutdown();
        }
    }

    /**
     * Members that start together claim mastership at the same time and reject each other. They
     * must not repeat this in step until the join timeout. The joiner of this test answers a claim
     * with a small delay, like a network, so that the first claims always overlap. A worker that
     * started first and a member that starts later must join the same cluster.
     */
    @Test
    void membersStartedTogetherShouldFormOneCluster() throws Exception {
        String clusterName = TestUtils.getClusterName("LiteNodeDropOutTcpIpJoinerTest_together");
        int[] ports = distinctPorts(4);
        String[] members = {HOST + ":" + ports[0], HOST + ":" + ports[1]};
        CountDownLatch workerIsWaiting = new CountDownLatch(1);
        CyclicBarrier joinTogether = new CyclicBarrier(2);

        ExecutorService executor = Executors.newFixedThreadPool(3);
        try {
            Config workerConfig = newConfig(clusterName, ports[2], members);
            workerConfig.setLiteMember(true);
            workerConfig.setProperty("hazelcast.max.join.seconds", "60");
            Future<HazelcastInstanceImpl> workerStart =
                    executor.submit(() -> startNode(workerConfig, workerIsWaiting));
            Assertions.assertTrue(workerIsWaiting.await(30, SECONDS));

            List<Future<HazelcastInstanceImpl>> starts = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                Config config = newConfig(clusterName, ports[i], members);
                config.setProperty("hazelcast.max.join.seconds", "30");
                config.setProperty("hazelcast.wait.seconds.before.join", "0");
                starts.add(executor.submit(() -> startTogether(config, joinTogether)));
            }

            List<HazelcastInstanceImpl> nodes = new ArrayList<>();
            nodes.add(starts.get(0).get(60, SECONDS));
            nodes.add(starts.get(1).get(60, SECONDS));
            nodes.add(workerStart.get(60, SECONDS));
            assertOneCluster(nodes);
            Address master = nodes.get(0).node.getClusterService().getMasterAddress();
            Assertions.assertNotEquals(ports[2], master.getPort(), "a worker is never the master");

            nodes.add(startNode(newConfig(clusterName, ports[3], members), null));
            assertOneCluster(nodes);
            Assertions.assertEquals(
                    master, nodes.get(3).node.getClusterService().getMasterAddress());
        } finally {
            executor.shutdownNow();
            HazelcastInstanceFactory.shutdownAll();
        }
    }

    /** A member whose claims are always rejected must give up when the join timeout ends. */
    @Test
    void rejectedMemberShouldStopAtTheJoinTimeout() throws Exception {
        try (RejectingPeer peer = new RejectingPeer("rejectedTimeout")) {
            Config config = peer.newMemberConfig(5);
            CountDownLatch rejected = new CountDownLatch(1);
            AtomicLong joinMillis = new AtomicLong();
            Assertions.assertThrows(
                    IllegalStateException.class,
                    () -> startRejectedMember(config, rejected, joinMillis));

            Assertions.assertEquals(0, rejected.getCount(), "the claim must have been rejected");
            Assertions.assertTrue(joinMillis.get() >= 4_000, "gave up after " + joinMillis);
            Assertions.assertTrue(joinMillis.get() < 10_000, "gave up after " + joinMillis);
        }
    }

    /** Interrupting a member that waits after a rejected claim must stop its join. */
    @Test
    void interruptedMemberShouldStopWaitingAfterARejectedClaim() throws Exception {
        try (RejectingPeer peer = new RejectingPeer("rejectedInterrupt")) {
            Config config = peer.newMemberConfig(60);
            CountDownLatch rejected = new CountDownLatch(1);
            AtomicReference<Throwable> error = new AtomicReference<>();
            Thread member =
                    new Thread(
                            () -> {
                                try {
                                    startRejectedMember(config, rejected, new AtomicLong());
                                } catch (Throwable t) {
                                    error.set(t);
                                }
                            },
                            "test-interrupt-rejected-claim");
            member.start();
            try {
                Assertions.assertTrue(rejected.await(30, SECONDS));
            } finally {
                member.interrupt();
            }
            member.join(SECONDS.toMillis(10));
            Assertions.assertFalse(member.isAlive(), "the member must stop after an interrupt");
            Assertions.assertInstanceOf(IllegalStateException.class, error.get());
        }
    }

    private static int[] distinctPorts(int count) {
        Set<Integer> ports = new LinkedHashSet<>();
        while (ports.size() < count) {
            ports.add(TestUtils.getAvailablePort());
        }
        return ports.stream().mapToInt(Integer::intValue).toArray();
    }

    /** All nodes must agree on the master and on the members. */
    private static void assertOneCluster(List<HazelcastInstanceImpl> nodes) {
        Set<Address> addresses =
                nodes.stream().map(n -> n.node.getThisAddress()).collect(Collectors.toSet());
        await().atMost(30, SECONDS)
                .untilAsserted(
                        () -> {
                            Address master =
                                    nodes.get(0).node.getClusterService().getMasterAddress();
                            Assertions.assertTrue(addresses.contains(master));
                            for (HazelcastInstanceImpl node : nodes) {
                                ClusterServiceImpl service = node.node.getClusterService();
                                Assertions.assertEquals(master, service.getMasterAddress());
                                Assertions.assertEquals(
                                        addresses,
                                        service.getMembers().stream()
                                                .map(Member::getAddress)
                                                .collect(Collectors.toSet()));
                            }
                        });
    }

    /** Starts a member and reports when its first rejected claim is over. */
    private static void startRejectedMember(
            Config config, CountDownLatch rejected, AtomicLong joinMillis) {
        startWithJoiner(
                config,
                node ->
                        new LiteNodeDropOutTcpIpJoiner(node) {
                            @Override
                            public void doJoin() {
                                Thread watcher = new Thread(this::awaitRejectedClaim);
                                watcher.setDaemon(true);
                                watcher.start();
                                long start = System.nanoTime();
                                super.doJoin();
                                joinMillis.set(NANOSECONDS.toMillis(System.nanoTime() - start));
                                watcher.interrupt();
                            }

                            private void awaitRejectedClaim() {
                                boolean claimed = false;
                                while (!Thread.currentThread().isInterrupted()) {
                                    boolean claiming = isClaimingMastership();
                                    if (claimed && !claiming) {
                                        rejected.countDown();
                                        return;
                                    }
                                    claimed |= claiming;
                                    LockSupport.parkNanos(MILLISECONDS.toNanos(1));
                                }
                            }
                        });
    }

    private static HazelcastInstanceImpl startWithJoiner(
            Config config, Function<Node, Joiner> joiner) {
        HazelcastInstanceProxy proxy =
                (HazelcastInstanceProxy)
                        HazelcastInstanceFactory.newHazelcastInstance(
                                config,
                                HazelcastInstanceFactory.createInstanceName(config),
                                new DefaultNodeContext() {
                                    @Override
                                    public Joiner createJoiner(Node node) {
                                        return joiner.apply(node);
                                    }
                                });
        return proxy.getOriginal();
    }

    private static HazelcastInstanceImpl startTogether(Config config, CyclicBarrier joinTogether) {
        return startWithJoiner(config, node -> new DelayedAnswerJoiner(node, joinTogether));
    }

    /** A reachable master must stay excluded when its address is permanently blacklisted. */
    @Test
    void retryMustNotClearAPermanentBlacklistEvenWhenTheMasterIsReachable() throws Exception {
        String clusterName = TestUtils.getClusterName("LiteNodeDropOutTcpIpJoinerTest_permanent");
        int masterPort = TestUtils.getAvailablePort();
        int workerPort = TestUtils.getAvailablePort();
        Address masterAddress = new Address(HOST, masterPort);
        HazelcastInstanceImpl master = startNode(newConfig(clusterName, masterPort), null);
        AtomicReference<HazelcastInstanceImpl> unexpectedWorker = new AtomicReference<>();
        try {
            Config workerConfig = newConfig(clusterName, workerPort, HOST + ":" + masterPort);
            workerConfig.setLiteMember(true);
            workerConfig.setProperty("hazelcast.max.join.seconds", "15");
            Assertions.assertThrows(
                    IllegalStateException.class,
                    () -> {
                        String instanceName =
                                HazelcastInstanceFactory.createInstanceName(workerConfig);
                        HazelcastInstanceProxy proxy =
                                (HazelcastInstanceProxy)
                                        HazelcastInstanceFactory.newHazelcastInstance(
                                                workerConfig,
                                                instanceName,
                                                new DefaultNodeContext() {
                                                    @Override
                                                    public Joiner createJoiner(Node node) {
                                                        return new LiteNodeDropOutTcpIpJoiner(
                                                                node) {
                                                            @Override
                                                            public void doJoin() {
                                                                // AbstractJoiner.join clears
                                                                // old entries before doJoin, so
                                                                // inject the permanent exclusion
                                                                // here.
                                                                blacklist(masterAddress, true);
                                                                super.doJoin();
                                                            }
                                                        };
                                                    }
                                                });
                        unexpectedWorker.set(proxy.getOriginal());
                    });
            Assertions.assertTrue(master.node.getClusterService().isJoined());
            Assertions.assertTrue(master.node.isMaster());
            Assertions.assertEquals(1, master.node.getClusterService().getMembers().size());
        } finally {
            if (unexpectedWorker.get() != null) {
                unexpectedWorker.get().shutdown();
            }
            master.shutdown();
        }
    }

    /**
     * Interrupting a worker whose candidates are all permanently blacklisted must stop the retry
     * loop promptly (rather than spinning until {@code hazelcast.max.join.seconds}), and the worker
     * must not join.
     */
    @Test
    void interruptedWorkerWithPermanentBlacklistShouldStopRetrying() throws Exception {
        String clusterName =
                TestUtils.getClusterName("LiteNodeDropOutTcpIpJoinerTest_interruptPermanent");
        int masterPort = TestUtils.getAvailablePort(); // never started
        int workerPort = TestUtils.getAvailablePort();
        Address masterAddress = new Address(HOST, masterPort);

        // Counts down once the retry loop reaches the unblacklist step, so the interrupt lands
        // deterministically while the worker is in the all-permanent-blacklist retry state.
        CountDownLatch retryLatch = new CountDownLatch(1);

        Config workerConfig = newConfig(clusterName, workerPort, HOST + ":" + masterPort);
        workerConfig.setLiteMember(true);
        workerConfig.setProperty("hazelcast.max.join.seconds", "60");

        AtomicReference<HazelcastInstanceImpl> workerRef = new AtomicReference<>();
        Thread workerThread =
                new Thread(
                        () -> {
                            try {
                                String instanceName =
                                        HazelcastInstanceFactory.createInstanceName(workerConfig);
                                HazelcastInstanceProxy proxy =
                                        (HazelcastInstanceProxy)
                                                HazelcastInstanceFactory.newHazelcastInstance(
                                                        workerConfig,
                                                        instanceName,
                                                        new DefaultNodeContext() {
                                                            @Override
                                                            public Joiner createJoiner(Node node) {
                                                                return new LiteNodeDropOutTcpIpJoiner(
                                                                        node) {
                                                                    @Override
                                                                    public void doJoin() {
                                                                        // AbstractJoiner.join
                                                                        // clears old entries
                                                                        // before doJoin, so inject
                                                                        // the permanent exclusion
                                                                        // here.
                                                                        blacklist(
                                                                                masterAddress,
                                                                                true);
                                                                        super.doJoin();
                                                                    }

                                                                    @Override
                                                                    public boolean unblacklist(
                                                                            Address address) {
                                                                        boolean result =
                                                                                super.unblacklist(
                                                                                        address);
                                                                        retryLatch.countDown();
                                                                        return result;
                                                                    }
                                                                };
                                                            }
                                                        });
                                workerRef.set(proxy.getOriginal());
                            } catch (Throwable ignored) {
                                // The join attempt is expected to fail after interruption.
                            }
                        },
                        "test-interrupt-permanent-blacklist");
        workerThread.start();

        try {
            Assertions.assertTrue(
                    retryLatch.await(30, SECONDS),
                    "worker should have entered the permanent-blacklist retry state");

            workerThread.interrupt();
            workerThread.join(SECONDS.toMillis(5));
            Assertions.assertFalse(
                    workerThread.isAlive(),
                    "worker should stop retrying promptly after interruption");
            Assertions.assertNull(workerRef.get(), "worker should not have joined");
        } finally {
            workerThread.interrupt();
            if (workerRef.get() != null) {
                workerRef.get().shutdown();
            }
            HazelcastInstanceFactory.shutdownAll();
        }
    }

    /**
     * A joiner that counts down the given latch whenever an address is blacklisted, so tests can
     * deterministically wait for the worker to reach the temporary-blacklist state.
     */
    private static class CountingBlacklistJoiner extends LiteNodeDropOutTcpIpJoiner {

        private final CountDownLatch blacklistLatch;

        CountingBlacklistJoiner(Node node, CountDownLatch blacklistLatch) {
            super(node);
            this.blacklistLatch = blacklistLatch;
        }

        @Override
        public void blacklist(Address address, boolean permanent) {
            super.blacklist(address, permanent);
            if (blacklistLatch != null) {
                blacklistLatch.countDown();
            }
        }
    }

    /**
     * Minimal {@link com.hazelcast.instance.impl.NodeContext} that wires in the joiner under test.
     */
    private static class LiteNodeDropOutJoinerContext extends DefaultNodeContext {

        private final CountDownLatch blacklistLatch;

        LiteNodeDropOutJoinerContext(CountDownLatch blacklistLatch) {
            this.blacklistLatch = blacklistLatch;
        }

        @Override
        public Joiner createJoiner(Node node) {
            return new CountingBlacklistJoiner(node, blacklistLatch);
        }
    }

    /** Starts to join together with the other member and delays the answer to a claim. */
    private static class DelayedAnswerJoiner extends LiteNodeDropOutTcpIpJoiner {

        private static final long NETWORK_DELAY_MILLIS = 50L;

        private final CyclicBarrier joinTogether;

        private DelayedAnswerJoiner(Node node, CyclicBarrier joinTogether) {
            super(node);
            this.joinTogether = joinTogether;
        }

        @Override
        public void doJoin() {
            try {
                joinTogether.await(30, SECONDS);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
            super.doJoin();
        }

        @Override
        public boolean isClaimingMastership() {
            LockSupport.parkNanos(MILLISECONDS.toNanos(NETWORK_DELAY_MILLIS));
            boolean claiming = super.isClaimingMastership();
            LockSupport.parkNanos(MILLISECONDS.toNanos(NETWORK_DELAY_MILLIS));
            return claiming;
        }
    }

    /** A member that never joins and rejects every claim, as if it always claims mastership. */
    private static class RejectingPeer implements AutoCloseable {

        private final String clusterName;
        private final int[] ports = distinctPorts(2);
        private final CountDownLatch closed = new CountDownLatch(1);
        private final Thread thread;

        private RejectingPeer(String name) throws InterruptedException {
            clusterName = TestUtils.getClusterName("LiteNodeDropOutTcpIpJoinerTest_" + name);
            CountDownLatch ready = new CountDownLatch(1);
            Config config = newConfig(clusterName, ports[0], HOST + ":" + ports[1]);
            thread =
                    new Thread(
                            () -> {
                                try {
                                    startWithJoiner(config, node -> rejectingJoiner(node, ready));
                                } catch (IllegalStateException expected) {
                                    // This member never joins.
                                }
                            },
                            "test-rejecting-peer");
            thread.start();
            Assertions.assertTrue(ready.await(30, SECONDS), "the peer must be started");
        }

        private Config newMemberConfig(int maxJoinSeconds) {
            Config config = newConfig(clusterName, ports[1], HOST + ":" + ports[0]);
            config.setProperty("hazelcast.max.join.seconds", String.valueOf(maxJoinSeconds));
            config.setProperty("hazelcast.wait.seconds.before.join", "0");
            return config;
        }

        private Joiner rejectingJoiner(Node node, CountDownLatch ready) {
            return new LiteNodeDropOutTcpIpJoiner(node) {
                @Override
                public void doJoin() {
                    ready.countDown();
                    try {
                        closed.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }

                @Override
                public boolean isClaimingMastership() {
                    return true;
                }
            };
        }

        @Override
        public void close() throws InterruptedException {
            closed.countDown();
            thread.join(SECONDS.toMillis(30));
            HazelcastInstanceFactory.shutdownAll();
        }
    }
}
