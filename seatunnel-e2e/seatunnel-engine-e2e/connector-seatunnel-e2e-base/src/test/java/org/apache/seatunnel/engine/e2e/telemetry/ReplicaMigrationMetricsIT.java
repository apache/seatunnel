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

package org.apache.seatunnel.engine.e2e.telemetry;

import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.server.NodeExtension;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;

import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.ClusterState;
import com.hazelcast.cluster.Member;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.config.NetworkConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.partition.InternalPartitionService;
import com.hazelcast.map.IMap;
import com.hazelcast.partition.MigrationListener;
import com.hazelcast.partition.MigrationState;
import com.hazelcast.partition.ReplicaMigrationEvent;
import com.hazelcast.spi.impl.eventservice.EventRegistration;
import io.prometheus.client.Collector.MetricFamilySamples;
import io.prometheus.client.Collector.MetricFamilySamples.Sample;

import java.lang.reflect.Field;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercises migration callbacks and Prometheus registration on a real Zeta cluster. */
class ReplicaMigrationMetricsIT {

    private static final String OUTCOMES = "seatunnel_engine_replica_migrations_total";
    private static final String SAMPLES =
            "seatunnel_engine_replica_migration_duration_samples_total";
    private static final String SECONDS =
            "seatunnel_engine_replica_migration_duration_seconds_total";

    @Test
    void membersObserveReplicaOutcomesAfterRedistributingPartitions()
            throws ReflectiveOperationException {
        String clusterName = "replica-migration-metrics-" + UUID.randomUUID();
        MigrationEvents firstEvents = new MigrationEvents();
        MigrationEvents secondEvents = new MigrationEvents();
        HazelcastInstanceImpl first = startMember(clusterName, null, true);
        try {
            IMap<Integer, Integer> data = first.getMap("rebalance-data");
            for (int key = 0; key < 64; key++) {
                data.put(key, key);
            }
            await().atMost(30, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    ownsPartition(first)
                                            && first.getPartitionService().isLocalMemberSafe());
            // Allow the second member to join while deferring the initial two-member rebalance.
            first.getCluster().changeClusterState(ClusterState.NO_MIGRATION);
            String seed = "127.0.0.1:" + first.getCluster().getLocalMember().getAddress().getPort();
            HazelcastInstanceImpl second = startMember(clusterName, seed, true);
            try {
                assertTrue(first.node.isMaster());
                assertFalse(second.node.isMaster());
                UUID firstProduction = productionListenerId(first);
                UUID secondProduction = productionListenerId(second);
                UUID firstReference = first.getPartitionService().addMigrationListener(firstEvents);
                UUID secondReference =
                        second.getPartitionService().addMigrationListener(secondEvents);
                await().atMost(10, TimeUnit.SECONDS)
                        .untilAsserted(
                                () -> {
                                    assertTrue(
                                            migrationRegistrations(first, first)
                                                    .containsAll(
                                                            Set.of(
                                                                    firstProduction,
                                                                    firstReference)));
                                    assertTrue(
                                            migrationRegistrations(first, second)
                                                    .containsAll(
                                                            Set.of(
                                                                    secondProduction,
                                                                    secondReference)));
                                });

                // Hazelcast rejects a state change while a join-triggered task is still queued
                // or while the two members disagree on the partition table's stamp.
                InternalPartitionService firstPartitions = first.node.getPartitionService();
                InternalPartitionService secondPartitions = second.node.getPartitionService();
                await().atMost(30, TimeUnit.SECONDS)
                        .until(
                                () ->
                                        !firstPartitions.hasOnGoingMigrationLocal()
                                                && !secondPartitions.hasOnGoingMigrationLocal()
                                                && firstPartitions.getPartitionStateStamp()
                                                        == secondPartitions
                                                                .getPartitionStateStamp());
                first.getCluster().changeClusterState(ClusterState.ACTIVE);
                await().atMost(30, TimeUnit.SECONDS)
                        .until(
                                () ->
                                        first.getCluster().getMembers().size() == 2
                                                && ownsPartition(second)
                                                && first.getPartitionService().isLocalMemberSafe()
                                                && second.getPartitionService()
                                                        .isLocalMemberSafe());
                awaitCompletedPlan(firstEvents, 0);
                awaitCompletedPlan(secondEvents, 0);
                OutcomeCounts firstBaseline = new OutcomeCounts(first, firstEvents);
                OutcomeCounts secondBaseline = new OutcomeCounts(second, secondEvents);

                HazelcastInstanceImpl third = startMember(clusterName, seed, false);
                try {
                    await().atMost(30, TimeUnit.SECONDS)
                            .until(
                                    () ->
                                            first.getCluster().getMembers().size() == 3
                                                    && ownsPartition(third)
                                                    && first.getPartitionService()
                                                            .isLocalMemberSafe()
                                                    && second.getPartitionService()
                                                            .isLocalMemberSafe()
                                                    && third.getPartitionService()
                                                            .isLocalMemberSafe());
                    awaitCompletedPlan(firstEvents, firstBaseline.finishedPlans);
                    awaitCompletedPlan(secondEvents, secondBaseline.finishedPlans);
                    assertObservedEvents(first, firstEvents, firstBaseline);
                    assertObservedEvents(second, secondEvents, secondBaseline);
                    assertDiagnosticsDeregister(first, second, secondProduction, secondReference);
                } finally {
                    third.shutdown();
                }
            } finally {
                second.shutdown();
            }
        } finally {
            first.shutdown();
        }
    }

    private static HazelcastInstanceImpl startMember(
            String clusterName, String seed, boolean telemetryEnabled) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(clusterName);
        config.getHazelcastConfig().setLiteMember(false);
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        config.getEngineConfig().getTelemetryConfig().getMetric().setEnabled(telemetryEnabled);
        config.getHazelcastConfig().setProperty("hazelcast.partition.count", "17");
        NetworkConfig network = new NetworkConfig().setPort(0);
        network.getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        JoinConfig join = network.getJoin();
        join.getMulticastConfig().setEnabled(false);
        join.getAutoDetectionConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(true);
        if (seed != null) {
            join.getTcpIpConfig().addMember(seed);
        }
        config.getHazelcastConfig().setNetworkConfig(network);
        return SeaTunnelServerStarter.createMasterHazelcastInstance(config);
    }

    private static boolean ownsPartition(HazelcastInstanceImpl member) {
        Member local = member.getCluster().getLocalMember();
        return member.getPartitionService().getPartitions().stream()
                .anyMatch(partition -> local.equals(partition.getOwner()));
    }

    private static void awaitCompletedPlan(MigrationEvents events, long previousPlans) {
        // Hazelcast 5.1.7 publishes a plan's outcomes before its finish event, using the same
        // migration-topic order key for every registration. When this member's reference callback
        // runs, the earlier outcomes have also passed through its production listener's event
        // queue.
        await().atMost(30, TimeUnit.SECONDS)
                .until(() -> events.finishedPlans.get() > previousPlans);
    }

    private static UUID productionListenerId(HazelcastInstanceImpl member)
            throws ReflectiveOperationException {
        Field field = NodeExtension.class.getDeclaredField("replicaMigrationListenerId");
        field.setAccessible(true);
        UUID id = (UUID) field.get(member.node.getNodeExtension());
        assertNotNull(id, "Missing production migration listener registration");
        return id;
    }

    private static void assertDiagnosticsDeregister(
            HazelcastInstanceImpl peer,
            HazelcastInstanceImpl member,
            UUID production,
            UUID reference) {
        // Keep the member connected so cluster departure cannot account for the removal.
        member.node.getNodeExtension().beforeShutdown(false);
        assertTrue(member.getLifecycleService().isRunning());
        assertTrue(scrape(member).isEmpty());

        Set<UUID> remaining = migrationRegistrations(member, member);
        assertFalse(remaining.contains(production));
        assertTrue(remaining.contains(reference));
        await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Set<UUID> peerRegistrations = migrationRegistrations(peer, member);
                            assertFalse(peerRegistrations.contains(production));
                            assertTrue(peerRegistrations.contains(reference));
                        });
    }

    private static Set<UUID> migrationRegistrations(
            HazelcastInstanceImpl observer, HazelcastInstanceImpl subscriber) {
        return observer.node.getNodeEngine().getEventService()
                .getRegistrations(
                        InternalPartitionService.SERVICE_NAME,
                        InternalPartitionService.MIGRATION_EVENT_TOPIC)
                .stream()
                .filter(
                        registration ->
                                registration
                                        .getSubscriber()
                                        .equals(subscriber.node.getThisAddress()))
                .map(EventRegistration::getId)
                .collect(Collectors.toSet());
    }

    private static void assertObservedEvents(
            HazelcastInstanceImpl member, MigrationEvents events, OutcomeCounts baseline) {
        Map<String, Map<String, Double>> metrics = scrape(member);
        OutcomeCounts current = new OutcomeCounts(metrics, events);
        long observedSuccesses = current.observedSuccesses - baseline.observedSuccesses;
        long observedFailures = current.observedFailures - baseline.observedFailures;
        double exportedSuccesses = current.exportedSuccesses - baseline.exportedSuccesses;
        double exportedFailures = current.exportedFailures - baseline.exportedFailures;
        System.out.printf(
                "Hazelcast member %s (master=%s) measured rebalance: "
                        + "observed success=%d, failure=%d; exported success=%.0f, failure=%.0f%n",
                member.getCluster().getLocalMember().getAddress(),
                member.node.isMaster(),
                observedSuccesses,
                observedFailures,
                exportedSuccesses,
                exportedFailures);
        assertTrue(
                observedSuccesses > 0, "No successful replica migrations in the measured window");
        assertEquals((double) observedSuccesses, exportedSuccesses);
        assertEquals((double) observedFailures, exportedFailures);
        assertEquals(Set.of("success", "failure"), metrics.keySet());
        for (Map<String, Double> outcome : metrics.values()) {
            assertEquals(Set.of(OUTCOMES, SAMPLES, SECONDS), outcome.keySet());
            assertTrue(outcome.get(SAMPLES) >= 0 && outcome.get(SAMPLES) <= outcome.get(OUTCOMES));
            assertTrue(outcome.get(SECONDS) >= 0);
        }
    }

    private static Map<String, Map<String, Double>> scrape(HazelcastInstanceImpl member) {
        NodeExtension extension = (NodeExtension) member.node.getNodeExtension();
        Enumeration<MetricFamilySamples> families =
                extension
                        .getCollectorRegistry()
                        .filteredMetricFamilySamples(Set.of(OUTCOMES, SAMPLES, SECONDS));
        Map<String, Map<String, Double>> metrics = new HashMap<>();
        while (families.hasMoreElements()) {
            for (Sample sample : families.nextElement().samples) {
                assertEquals(2, sample.labelNames.size());
                int clusterLabel = sample.labelNames.indexOf("cluster");
                int outcomeLabel = sample.labelNames.indexOf("outcome");
                assertTrue(clusterLabel >= 0 && outcomeLabel >= 0);
                assertEquals(
                        member.getConfig().getClusterName(), sample.labelValues.get(clusterLabel));
                metrics.computeIfAbsent(
                                sample.labelValues.get(outcomeLabel), key -> new HashMap<>())
                        .put(sample.name, sample.value);
            }
        }
        return metrics;
    }

    private static final class OutcomeCounts {
        private final long observedSuccesses;
        private final long observedFailures;
        private final double exportedSuccesses;
        private final double exportedFailures;
        private final long finishedPlans;

        private OutcomeCounts(HazelcastInstanceImpl member, MigrationEvents events) {
            this(scrape(member), events);
        }

        private OutcomeCounts(Map<String, Map<String, Double>> metrics, MigrationEvents events) {
            observedSuccesses = events.successes.get();
            observedFailures = events.failures.get();
            exportedSuccesses = metrics.get("success").get(OUTCOMES);
            exportedFailures = metrics.get("failure").get(OUTCOMES);
            finishedPlans = events.finishedPlans.get();
        }
    }

    private static final class MigrationEvents implements MigrationListener {
        private final AtomicLong successes = new AtomicLong();
        private final AtomicLong failures = new AtomicLong();
        private final AtomicLong finishedPlans = new AtomicLong();

        @Override
        public void migrationStarted(MigrationState state) {}

        @Override
        public void migrationFinished(MigrationState state) {
            if (state.getPlannedMigrations() > 0 && state.getRemainingMigrations() == 0) {
                finishedPlans.incrementAndGet();
            }
        }

        @Override
        public void replicaMigrationCompleted(ReplicaMigrationEvent event) {
            successes.incrementAndGet();
        }

        @Override
        public void replicaMigrationFailed(ReplicaMigrationEvent event) {
            failures.incrementAndGet();
        }
    }
}
