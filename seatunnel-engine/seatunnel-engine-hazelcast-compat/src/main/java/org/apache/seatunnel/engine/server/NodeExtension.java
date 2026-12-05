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
import org.apache.seatunnel.engine.hazelcast.compat.LegacyJobOperations;
import org.apache.seatunnel.engine.hazelcast.compat.TaskCommandMemberOperation;
import org.apache.seatunnel.engine.hazelcast.compat.TaskGroupMemberOperation;
import org.apache.seatunnel.engine.server.log.Log4j2HttpGetCommandProcessor;
import org.apache.seatunnel.engine.server.log.Log4j2HttpPostCommandProcessor;
import org.apache.seatunnel.engine.server.protocol.EngineLegacyJobOperations;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;
import org.apache.seatunnel.engine.server.rest.RestHttpGetCommandProcessor;
import org.apache.seatunnel.engine.server.rest.RestHttpPostCommandProcessor;
import org.apache.seatunnel.engine.server.rpc.TaskCommandService;
import org.apache.seatunnel.engine.server.rpc.TaskGroupQueryService;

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

import static com.hazelcast.internal.ascii.TextCommandConstants.TextCommandType.HTTP_GET;
import static com.hazelcast.internal.ascii.TextCommandConstants.TextCommandType.HTTP_POST;

public class NodeExtension extends DefaultNodeExtension
        implements MemberServices,
                LegacyJobOperations.Provider,
                TaskGroupMemberOperation.Handler,
                TaskCommandMemberOperation.Handler {

    @Override
    public void handleTaskCommand(byte[] request) throws Exception {
        TaskCommandService.execute(seaTunnelServer, request);
    }

    @Override
    public byte[] handleTaskGroupQuery(byte[] request) throws Exception {
        return TaskGroupQueryService.respond(seaTunnelServer, request);
    }

    private final LegacyJobOperations legacyJobOperations = new EngineLegacyJobOperations();

    @Override
    public LegacyJobOperations legacyJobOperations() {
        return legacyJobOperations;
    }

    private final NodeExtensionCommon extCommon;
    @Getter private final CollectorRegistry collectorRegistry;
    @Getter private final SeaTunnelServer seaTunnelServer;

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
