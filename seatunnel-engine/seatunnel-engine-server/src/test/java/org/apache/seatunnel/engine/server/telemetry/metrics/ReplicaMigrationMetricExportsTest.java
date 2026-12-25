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

package org.apache.seatunnel.engine.server.telemetry.metrics;

import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.NodeExtension;
import org.apache.seatunnel.engine.server.telemetry.metrics.exports.ReplicaMigrationMetricExports;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.hazelcast.config.Config;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.internal.partition.InternalPartitionService;
import com.hazelcast.logging.ILogger;
import com.hazelcast.partition.MigrationListener;
import com.hazelcast.partition.ReplicaMigrationEvent;
import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.exporter.common.TextFormat;

import java.io.StringWriter;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ReplicaMigrationMetricExportsTest {

    private static final String PREFIX = "seatunnel_engine_replica_migration";
    private static final String OUTCOMES = PREFIX + "s_total";
    private static final String SAMPLES = PREFIX + "_duration_samples_total";
    private static final String SECONDS = PREFIX + "_duration_seconds_total";

    @Test
    void exportsTerminalOutcomesAndPositiveDurations() throws Exception {
        Node node = mock(Node.class);
        when(node.getConfig()).thenReturn(new Config().setClusterName("test-cluster"));
        ReplicaMigrationMetricExports observer = new ReplicaMigrationMetricExports(node);
        CollectorRegistry registry = new CollectorRegistry(true);
        observer.register(registry);

        observer.migrationStarted(null);
        observer.migrationFinished(null);
        assertSample(registry, OUTCOMES, "success", 0);
        assertSample(registry, OUTCOMES, "failure", 0);

        observer.replicaMigrationCompleted(event(120));
        assertSample(registry, OUTCOMES, "success", 1);
        assertSample(registry, SAMPLES, "success", 1);
        assertSample(registry, SECONDS, "success", 0.120);

        observer.replicaMigrationCompleted(event(0));
        observer.replicaMigrationFailed(event(70));
        assertSample(registry, OUTCOMES, "success", 2);
        assertSample(registry, SAMPLES, "success", 1);
        assertSample(registry, SECONDS, "success", 0.120);
        assertSample(registry, OUTCOMES, "failure", 1);
        assertSample(registry, SAMPLES, "failure", 1);
        assertSample(registry, SECONDS, "failure", 0.070);

        StringWriter prometheus = new StringWriter();
        TextFormat.write004(prometheus, registry.metricFamilySamples());
        for (String metric : new String[] {OUTCOMES, SAMPLES, SECONDS}) {
            assertTrue(prometheus.toString().contains("# TYPE " + metric + " counter\n"));
        }
        StringWriter openMetrics = new StringWriter();
        TextFormat.writeOpenMetrics100(openMetrics, registry.metricFamilySamples());
        assertTrue(openMetrics.toString().contains("# TYPE " + PREFIX + "s counter\n"));
        assertTrue(openMetrics.toString().contains(OUTCOMES + "{"));
        verify(node, never()).isMaster();
        verify(node, never()).getNodeEngine();
    }

    @Test
    void reusedConfigurationRegistersIndependentObserversOnce() {
        SeaTunnelConfig config = config(true);
        Node first = node(config);
        Node second = node(config);
        NodeExtension firstExtension = new NodeExtension(first, config);
        NodeExtension secondExtension = new NodeExtension(second, config);

        firstExtension.beforeJoin();
        firstExtension.beforeJoin();
        secondExtension.beforeJoin();

        ArgumentCaptor<MigrationListener> firstObserver =
                ArgumentCaptor.forClass(MigrationListener.class);
        verify(first.getPartitionService()).addMigrationListener(firstObserver.capture());
        verify(second.getPartitionService()).addMigrationListener(any());
        assertTrue(config.getHazelcastConfig().getListenerConfigs().isEmpty());

        firstExtension.registerReplicaMigrationMetrics();
        secondExtension.registerReplicaMigrationMetrics();
        firstObserver.getValue().replicaMigrationCompleted(event(50));
        assertSample(firstExtension.getCollectorRegistry(), OUTCOMES, "success", 1);
        assertSample(secondExtension.getCollectorRegistry(), OUTCOMES, "success", 0);
    }

    @Test
    void disabledOrFailedRegistrationLeavesObserverUnavailable() {
        SeaTunnelConfig disabled = config(false);
        Node disabledNode = node(disabled);
        NodeExtension disabledExtension = new NodeExtension(disabledNode, disabled);
        disabledExtension.beforeJoin();
        disabledExtension.registerReplicaMigrationMetrics();
        disabledExtension.beforeShutdown(false);
        assertNull(sample(disabledExtension.getCollectorRegistry(), OUTCOMES, "success"));
        verify(disabledNode.getPartitionService(), never()).addMigrationListener(any());
        verify(disabledNode.getPartitionService(), never()).removeMigrationListenerAsync(any());

        SeaTunnelConfig enabled = config(true);
        Node failingNode = node(enabled);
        when(failingNode.getPartitionService().addMigrationListener(any()))
                .thenThrow(new IllegalStateException("registration failed"));
        NodeExtension failingExtension = new NodeExtension(failingNode, enabled);
        failingExtension.beforeJoin();
        failingExtension.registerReplicaMigrationMetrics();
        failingExtension.beforeShutdown(false);
        assertNull(sample(failingExtension.getCollectorRegistry(), OUTCOMES, "success"));
        verify(failingNode.getPartitionService(), never()).removeMigrationListenerAsync(any());
    }

    @Test
    void shutdownRemovesTheExactListenerAndUnregistersItsMetrics() {
        SeaTunnelConfig config = config(true);
        Node node = node(config);
        InternalPartitionService partitions = node.getPartitionService();
        UUID registrationId = UUID.randomUUID();
        when(partitions.addMigrationListener(any())).thenReturn(registrationId);
        when(partitions.removeMigrationListenerAsync(registrationId))
                .thenReturn(CompletableFuture.completedFuture(true));
        NodeExtension extension = new NodeExtension(node, config);

        extension.beforeJoin();
        extension.registerReplicaMigrationMetrics();
        assertSample(extension.getCollectorRegistry(), OUTCOMES, "success", 0);

        extension.beforeShutdown(false);
        extension.beforeShutdown(false);
        extension.registerReplicaMigrationMetrics();

        verify(partitions).removeMigrationListenerAsync(registrationId);
        assertNull(sample(extension.getCollectorRegistry(), OUTCOMES, "success"));
    }

    @Test
    void shutdownBeforeCollectorPublicationStillRemovesTheListener() {
        SeaTunnelConfig config = config(true);
        Node node = node(config);
        InternalPartitionService partitions = node.getPartitionService();
        UUID registrationId = UUID.randomUUID();
        when(partitions.addMigrationListener(any())).thenReturn(registrationId);
        when(partitions.removeMigrationListenerAsync(registrationId))
                .thenReturn(CompletableFuture.completedFuture(true));
        NodeExtension extension = new NodeExtension(node, config);

        extension.beforeJoin();
        extension.beforeShutdown(true);
        extension.registerReplicaMigrationMetrics();

        verify(partitions).removeMigrationListenerAsync(registrationId);
        assertNull(sample(extension.getCollectorRegistry(), OUTCOMES, "success"));
    }

    private static SeaTunnelConfig config(boolean enabled) {
        SeaTunnelConfig config = new SeaTunnelConfig();
        config.getHazelcastConfig().setClusterName("test-cluster");
        config.getEngineConfig().getTelemetryConfig().getMetric().setEnabled(enabled);
        return config;
    }

    private static Node node(SeaTunnelConfig config) {
        Node node = mock(Node.class);
        InternalPartitionService partitions = mock(InternalPartitionService.class);
        when(node.getPartitionService()).thenReturn(partitions);
        when(partitions.addMigrationListener(any())).thenReturn(UUID.randomUUID());
        when(node.getConfig()).thenReturn(config.getHazelcastConfig());
        when(node.getLogger("com.hazelcast.system")).thenReturn(mock(ILogger.class));
        return node;
    }

    private static ReplicaMigrationEvent event(long elapsedMillis) {
        ReplicaMigrationEvent event = mock(ReplicaMigrationEvent.class);
        when(event.getElapsedTime()).thenReturn(elapsedMillis);
        return event;
    }

    private static void assertSample(
            CollectorRegistry registry, String name, String outcome, double expected) {
        assertEquals(expected, sample(registry, name, outcome));
    }

    private static Double sample(CollectorRegistry registry, String name, String outcome) {
        return registry.getSampleValue(
                name, new String[] {"cluster", "outcome"}, new String[] {"test-cluster", outcome});
    }
}
