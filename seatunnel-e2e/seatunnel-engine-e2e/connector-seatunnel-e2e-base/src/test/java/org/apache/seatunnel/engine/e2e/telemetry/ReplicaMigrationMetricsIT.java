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

import com.hazelcast.cluster.Member;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.config.ListenerConfig;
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

import java.time.Duration;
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
    void membersObserveReplicaOutcomesAfterRedistributingPartitions() {
        String clusterName = "replica-migration-metrics-" + UUID.randomUUID();
        MigrationEvents firstEvents = new MigrationEvents();
        MigrationEvents secondEvents = new MigrationEvents();
        HazelcastInstanceImpl first = startMember(clusterName, null, firstEvents);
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
            double firstBaseline = successCount(first);

            String seed = "127.0.0.1:" + first.getCluster().getLocalMember().getAddress().getPort();
            HazelcastInstanceImpl second = startMember(clusterName, seed, secondEvents);
            try {
                await().atMost(30, TimeUnit.SECONDS)
                        .until(
                                () ->
                                        first.getCluster().getMembers().size() == 2
                                                && ownsPartition(second)
                                                && first.getPartitionService().isLocalMemberSafe()
                                                && second.getPartitionService()
                                                        .isLocalMemberSafe());
                await().atMost(30, TimeUnit.SECONDS)
                        .until(
                                () ->
                                        firstEvents.finishedPlans.get() > 0
                                                && successCount(first) > firstBaseline);

                // A joining observer can miss events before its registration reaches the master.
                if (secondEvents.finishedPlans.get() == 0 || secondEvents.successes.get() == 0) {
                    long firstPlans = firstEvents.finishedPlans.get();
                    HazelcastInstanceImpl third = startMember(clusterName, seed, null);
                    try {
                        await().atMost(30, TimeUnit.SECONDS)
                                .until(
                                        () ->
                                                ownsPartition(third)
                                                        && firstEvents.finishedPlans.get()
                                                                > firstPlans
                                                        && secondEvents.finishedPlans.get() > 0
                                                        && first.getPartitionService()
                                                                .isLocalMemberSafe()
                                                        && second.getPartitionService()
                                                                .isLocalMemberSafe());
                        assertObservedEvents(first, firstEvents);
                        assertObservedEvents(second, secondEvents);
                    } finally {
                        third.shutdown();
                    }
                } else {
                    assertObservedEvents(first, firstEvents);
                    assertObservedEvents(second, secondEvents);
                }
                assertTrue(first.node.isMaster());
                assertFalse(second.node.isMaster());
                assertDiagnosticsDeregister(first, second);
            } finally {
                second.shutdown();
            }
        } finally {
            first.shutdown();
        }
    }

    private static HazelcastInstanceImpl startMember(
            String clusterName, String seed, MigrationEvents events) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(clusterName);
        config.getHazelcastConfig().setLiteMember(false);
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        config.getEngineConfig().getTelemetryConfig().getMetric().setEnabled(events != null);
        config.getHazelcastConfig().setProperty("hazelcast.partition.count", "17");
        if (events != null) {
            config.getHazelcastConfig()
                    .addListenerConfig(new ListenerConfig().setImplementation(events));
        }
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

    private static double successCount(HazelcastInstanceImpl member) {
        Map<String, Double> success = scrape(member).get("success");
        assertNotNull(success);
        assertNotNull(success.get(OUTCOMES));
        return success.get(OUTCOMES);
    }

    private static void assertDiagnosticsDeregister(
            HazelcastInstanceImpl peer, HazelcastInstanceImpl member) {
        Set<UUID> registrations = migrationRegistrations(member, member);
        assertEquals(2, registrations.size());
        await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> assertEquals(registrations, migrationRegistrations(peer, member)));

        // Keep the member connected so cluster departure cannot account for the removal.
        member.node.getNodeExtension().beforeShutdown(false);
        assertTrue(member.getLifecycleService().isRunning());
        assertTrue(scrape(member).isEmpty());

        Set<UUID> remaining = migrationRegistrations(member, member);
        assertEquals(1, remaining.size());
        assertTrue(registrations.containsAll(remaining));
        await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(() -> assertEquals(remaining, migrationRegistrations(peer, member)));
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

    private static void assertObservedEvents(HazelcastInstanceImpl member, MigrationEvents events) {
        // The finish event follows that plan's outcomes on Hazelcast's ordered event topic.
        // Keep checking briefly to catch a duplicate dispatch queued behind the reference listener.
        await().during(Duration.ofMillis(300))
                .atMost(10, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Map<String, Map<String, Double>> metrics = scrape(member);
                            assertTrue(events.successes.get() > 0);
                            assertEquals(
                                    (double) events.successes.get(),
                                    metrics.get("success").get(OUTCOMES));
                            assertEquals(
                                    (double) events.failures.get(),
                                    metrics.get("failure").get(OUTCOMES));
                        });
        Map<String, Map<String, Double>> metrics = scrape(member);
        System.out.printf(
                "Hazelcast member %s (master=%s) received %d successful and %d failed "
                        + "replica migrations. Exported metrics %s%n",
                member.getCluster().getLocalMember().getAddress(),
                member.node.isMaster(),
                events.successes.get(),
                events.failures.get(),
                metrics);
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

    private static final class MigrationEvents implements MigrationListener {
        private final AtomicLong successes = new AtomicLong();
        private final AtomicLong failures = new AtomicLong();
        private final AtomicLong finishedPlans = new AtomicLong();

        @Override
        public void migrationStarted(MigrationState state) {}

        @Override
        public void migrationFinished(MigrationState state) {
            finishedPlans.incrementAndGet();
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
