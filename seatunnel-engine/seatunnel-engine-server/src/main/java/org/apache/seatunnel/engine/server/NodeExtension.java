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

import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.server.log.Log4j2HttpGetCommandProcessor;
import org.apache.seatunnel.engine.server.log.Log4j2HttpPostCommandProcessor;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;
import org.apache.seatunnel.engine.server.rest.RestHttpGetCommandProcessor;
import org.apache.seatunnel.engine.server.rest.RestHttpPostCommandProcessor;
import org.apache.seatunnel.engine.server.telemetry.metrics.exports.ReplicaMigrationMetricExports;

import com.hazelcast.cluster.ClusterState;
import com.hazelcast.instance.impl.DefaultNodeExtension;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.internal.ascii.TextCommandService;
import com.hazelcast.internal.ascii.TextCommandServiceImpl;
import io.prometheus.client.Collector.MetricFamilySamples;
import io.prometheus.client.CollectorRegistry;
import lombok.Getter;
import lombok.NonNull;

import java.util.Enumeration;
import java.util.Map;
import java.util.UUID;

import static com.hazelcast.internal.ascii.TextCommandConstants.TextCommandType.HTTP_GET;
import static com.hazelcast.internal.ascii.TextCommandConstants.TextCommandType.HTTP_POST;

public class NodeExtension extends DefaultNodeExtension {
    private final NodeExtensionCommon extCommon;
    @Getter private final CollectorRegistry collectorRegistry;
    @Getter private final SeaTunnelServer seaTunnelServer;
    private final boolean metricsEnabled;
    private ReplicaMigrationMetricExports replicaMigrationMetricExports;
    private UUID replicaMigrationListenerId;
    private boolean replicaMigrationMetricsRegistered;

    /**
     * Creates the Engine extension of one Hazelcast node.
     *
     * @param node owning Hazelcast node
     * @param seaTunnelConfig Engine and cluster configuration
     */
    public NodeExtension(@NonNull Node node, @NonNull SeaTunnelConfig seaTunnelConfig) {
        this(node, seaTunnelConfig, new ResourceManagerFactory());
    }

    public NodeExtension(
            @NonNull Node node,
            @NonNull SeaTunnelConfig seaTunnelConfig,
            @NonNull ResourceManagerFactory resourceManagerFactory) {
        super(node);
        seaTunnelServer = new SeaTunnelServer(seaTunnelConfig, resourceManagerFactory);
        extCommon = new NodeExtensionCommon(node, seaTunnelServer);
        collectorRegistry = new CollectorRegistry(true);
        metricsEnabled =
                seaTunnelConfig.getEngineConfig().getTelemetryConfig().getMetric().isEnabled();
    }

    /** Returns process-wide metrics followed by metrics for this node. */
    public Enumeration<MetricFamilySamples> getMetricFamilySamples() {
        return new ConcatenatedEnumeration<>(
                CollectorRegistry.defaultRegistry.metricFamilySamples(),
                collectorRegistry.metricFamilySamples());
    }

    @Override
    public void beforeStart() {
        // TODO Get Config from Node here
        super.beforeStart();
    }

    /** Registers the member-local observer before Hazelcast joins and starts receiving moves. */
    @Override
    public synchronized void beforeJoin() {
        super.beforeJoin();
        if (!metricsEnabled || replicaMigrationMetricExports != null) {
            return;
        }
        ReplicaMigrationMetricExports observer = new ReplicaMigrationMetricExports(node);
        try {
            // The member is active and has not joined yet.
            replicaMigrationListenerId = node.getPartitionService().addMigrationListener(observer);
            replicaMigrationMetricExports = observer;
        } catch (RuntimeException e) {
            systemLogger.warning("Could not register the replica migration metrics listener", e);
        }
    }

    /** Registers the collector only while its Hazelcast listener is active. */
    public synchronized void registerReplicaMigrationMetrics() {
        if (replicaMigrationMetricExports != null && !replicaMigrationMetricsRegistered) {
            replicaMigrationMetricExports.register(collectorRegistry);
            replicaMigrationMetricsRegistered = true;
        }
    }

    /** Removes the observer while Hazelcast's event service is still available. */
    @Override
    public synchronized void beforeShutdown(boolean terminate) {
        super.beforeShutdown(terminate);
        UUID registrationId = replicaMigrationListenerId;
        if (registrationId == null) {
            return;
        }
        if (replicaMigrationMetricsRegistered) {
            collectorRegistry.unregister(replicaMigrationMetricExports);
            replicaMigrationMetricsRegistered = false;
        }
        replicaMigrationMetricExports = null;
        replicaMigrationListenerId = null;
        try {
            // Hazelcast removes the local registration before notifying peers asynchronously.
            node.getPartitionService()
                    .removeMigrationListenerAsync(registrationId)
                    .whenComplete(
                            (removed, failure) -> {
                                if (failure != null) {
                                    systemLogger.warning(
                                            "Could not remove the replica migration metrics listener",
                                            failure);
                                }
                            });
        } catch (RuntimeException e) {
            systemLogger.warning("Could not remove the replica migration metrics listener", e);
        }
    }

    @Override
    public void afterStart() {
        super.afterStart();
        extCommon.afterStart();
    }

    @Override
    public void beforeClusterStateChange(
            ClusterState currState, ClusterState requestedState, boolean isTransient) {
        super.beforeClusterStateChange(currState, requestedState, isTransient);
        extCommon.beforeClusterStateChange(requestedState);
    }

    @Override
    public void onClusterStateChange(ClusterState newState, boolean isTransient) {
        super.onClusterStateChange(newState, isTransient);
        extCommon.onClusterStateChange(newState);
    }

    @Override
    public Map<String, Object> createExtensionServices() {
        return extCommon.createExtensionServices();
    }

    @Override
    public TextCommandService createTextCommandService() {
        return new TextCommandServiceImpl(node) {
            {
                register(HTTP_GET, new Log4j2HttpGetCommandProcessor(this));
                register(HTTP_POST, new Log4j2HttpPostCommandProcessor(this));
                register(HTTP_GET, new RestHttpGetCommandProcessor(this));
                register(HTTP_POST, new RestHttpPostCommandProcessor(this));
            }
        };
    }

    @Override
    public void printNodeInfo() {
        extCommon.printNodeInfo(systemLogger);
    }

    private static final class ConcatenatedEnumeration<T> implements Enumeration<T> {
        private final Enumeration<T> first;
        private final Enumeration<T> second;

        private ConcatenatedEnumeration(Enumeration<T> first, Enumeration<T> second) {
            this.first = first;
            this.second = second;
        }

        @Override
        public boolean hasMoreElements() {
            return first.hasMoreElements() || second.hasMoreElements();
        }

        @Override
        public T nextElement() {
            return first.hasMoreElements() ? first.nextElement() : second.nextElement();
        }
    }
}
