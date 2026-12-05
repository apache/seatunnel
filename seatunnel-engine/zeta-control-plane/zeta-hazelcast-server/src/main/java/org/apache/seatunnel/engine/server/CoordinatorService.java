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
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.compat.hazelcast.HazelcastDeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;
import org.apache.seatunnel.engine.server.service.jar.ConnectorPackageService;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.services.MembershipServiceEvent;
import com.hazelcast.spi.impl.NodeEngineImpl;

/** Binary entry points for the 3.1 coordinator member service. */
public class CoordinatorService extends JobDispatcher {
    public CoordinatorService(
            NodeEngineImpl node,
            SeaTunnelServer member,
            SeaTunnelEngineContext context,
            EngineConfig config) {
        this(node, member, context, config, new ResourceManagerFactory());
    }

    public CoordinatorService(
            NodeEngineImpl node,
            SeaTunnelServer member,
            SeaTunnelEngineContext context,
            EngineConfig config,
            ResourceManagerFactory resourceManagerFactory) {
        super(member, context, config, resourceManagerFactory);
    }

    public PassiveCompletableFuture<Void> submitJob(
            long jobId, Data deployment, boolean fromSavepoint) {
        return submitDeployment(
                jobId, HazelcastDeploymentPayloadCodec.bytes(deployment), fromSavepoint);
    }

    public void failedTaskOnMemberRemoved(MembershipServiceEvent event) {
        failedTaskOnMemberRemoved(
                HazelcastMemberEndpoints.toEndpoint(event.getMember().getAddress()));
    }

    public void memberRemoved(MembershipServiceEvent event) {
        memberRemoved(HazelcastMemberEndpoints.toEndpoint(event.getMember().getAddress()));
    }

    @Override
    public ConnectorPackageService getConnectorPackageService() {
        return (ConnectorPackageService) super.getConnectorPackageService();
    }

    @Override
    public JobMaster getJobMaster(Long jobId) {
        return (JobMaster) super.getJobMaster(jobId);
    }

    @Override
    public JobHistoryService getJobHistoryService() {
        return (JobHistoryService) super.getJobHistoryService();
    }

    @Override
    public org.apache.seatunnel.engine.server.resourcemanager.ResourceManager getResourceManager() {
        return (org.apache.seatunnel.engine.server.resourcemanager.ResourceManager)
                super.getResourceManager();
    }

    @Override
    public org.apache.seatunnel.engine.server.resourcemanager.ResourceManager
            getInitializedResourceManager() {
        return (org.apache.seatunnel.engine.server.resourcemanager.ResourceManager)
                super.getInitializedResourceManager();
    }
}
