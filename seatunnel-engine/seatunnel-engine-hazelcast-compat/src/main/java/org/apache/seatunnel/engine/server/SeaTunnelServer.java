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

import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.exception.EngineOperationException;
import org.apache.seatunnel.engine.hazelcast.compat.HazelcastMemberRpcOperation;
import org.apache.seatunnel.engine.server.observability.RealtimeMetricsService;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;
import org.apache.seatunnel.engine.server.service.jar.ConnectorPackageService;
import org.apache.seatunnel.engine.server.service.slot.SlotService;

import com.hazelcast.internal.services.ManagedService;
import com.hazelcast.internal.services.MembershipAwareService;
import com.hazelcast.internal.services.MembershipServiceEvent;
import com.hazelcast.jet.impl.LiveOperationRegistry;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.LiveOperations;
import com.hazelcast.spi.impl.operationservice.LiveOperationsTracker;

import java.util.Properties;

/** Hazelcast managed-service facade used by SeaTunnel 3.1.0 nodes and embedded clients. */
public class SeaTunnelServer extends EngineMember
        implements ManagedService, MembershipAwareService, LiveOperationsTracker {
    private final LiveOperationRegistry liveOperationRegistry = new LiveOperationRegistry();
    private NodeEngineImpl nodeEngine;
    private SeaTunnelHealthMonitor seaTunnelHealthMonitor;

    /** Returns the resource manager factory passed to the 3.1 member constructor. */
    public ResourceManagerFactory getResourceManagerFactory() {
        return ResourceManagerFactory.forDeployment(getResourceManagerDeployment());
    }

    public SeaTunnelServer(SeaTunnelConfig config) {
        this(config, new ResourceManagerFactory());
    }

    public SeaTunnelServer(SeaTunnelConfig config, ResourceManagerFactory resourceManagerFactory) {
        super(config, resourceManagerFactory);
    }

    @Override
    public ConnectorPackageService getConnectorPackageService() {
        return (ConnectorPackageService) super.getConnectorPackageService();
    }

    @Override
    public SeaTunnelConfig getSeaTunnelConfig() {
        return (SeaTunnelConfig) super.getSeaTunnelConfig();
    }

    @Override
    public RealtimeMetricsService getRealtimeMetricsService() {
        return (RealtimeMetricsService) super.getRealtimeMetricsService();
    }

    @Override
    public SlotService getSlotService() {
        return (SlotService) super.getSlotService();
    }

    public NodeEngineImpl getNodeEngine() {
        return nodeEngine;
    }

    public LiveOperationRegistry getLiveOperationRegistry() {
        return liveOperationRegistry;
    }

    public SeaTunnelHealthMonitor getSeaTunnelHealthMonitor() {
        return seaTunnelHealthMonitor;
    }

    @Override
    public void init(NodeEngine engine, Properties properties) {
        nodeEngine = (NodeEngineImpl) engine;
        HazelcastMemberRpcOperation.registerExecutor(nodeEngine);
        seaTunnelHealthMonitor =
                new SeaTunnelHealthMonitor(
                        nodeEngine.getNode(),
                        () ->
                                getClusterBackend() != null
                                        && getClusterBackend().isLocalCoordinator());
        startMember();
    }

    @Override
    public void memberAdded(MembershipServiceEvent event) {}

    @Override
    public void memberRemoved(MembershipServiceEvent event) {
        memberRemoved(HazelcastMemberEndpoints.toEndpoint(event.getMember().getAddress()));
    }

    @Override
    public void reset() {}

    @Override
    public void populate(LiveOperations operations) {}

    @Override
    public TaskExecutionService getTaskExecutionService() {
        return (TaskExecutionService) super.getTaskExecutionService();
    }

    @Override
    public CoordinatorService getCoordinatorService() {
        try {
            return (CoordinatorService) super.getCoordinatorService();
        } catch (EngineOperationException failure) {
            throw ReleasedOperationFailures.toWire(failure);
        }
    }

    @Override
    public CoordinatorService awaitCoordinatorService(long timeoutMillis)
            throws InterruptedException {
        try {
            return (CoordinatorService) super.awaitCoordinatorService(timeoutMillis);
        } catch (EngineOperationException failure) {
            throw ReleasedOperationFailures.toWire(failure);
        }
    }
}
