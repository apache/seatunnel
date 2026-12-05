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
import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.common.exception.JobRestoreInProgressException;
import org.apache.seatunnel.engine.common.exception.MissingJobException;
import org.apache.seatunnel.engine.common.exception.RestoringJobException;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.compat.hazelcast.HazelcastDeploymentPayloadCodec;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.master.cleanup.JobCleanupRecord;
import org.apache.seatunnel.engine.server.master.cleanup.PipelineCleanupRecord;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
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

    @Override
    public PassiveCompletableFuture<Void> submitDeployment(
            long jobId, byte[] deployment, boolean fromSavepoint) {
        return ReleasedOperationFailures.toWire(
                super.submitDeployment(jobId, deployment, fromSavepoint));
    }

    @Override
    public PassiveCompletableFuture<Void> savePoint(long jobId) {
        return ReleasedOperationFailures.toWire(super.savePoint(jobId));
    }

    @Override
    public JobDAGInfo getJobInfo(long jobId) {
        try {
            return super.getJobInfo(jobId);
        } catch (MissingJobException missing) {
            throw new JobNotFoundException(missing.getMessage(), missing.getCause());
        }
    }

    @Override
    public void updateTaskExecutionState(TaskExecutionState state) {
        try {
            super.updateTaskExecutionState(state);
        } catch (MissingJobException missing) {
            throw new JobNotFoundException(missing.getMessage(), missing.getCause());
        } catch (RestoringJobException restoring) {
            throw new JobRestoreInProgressException(restoring.getMessage(), restoring.getCause());
        }
    }

    public void schedulePendingJobCleanup(long jobId, JobCleanupRecord record) {
        super.schedulePendingJobCleanup(jobId, record == null ? null : record.toPending());
    }

    void processPendingPipelineCleanup(PipelineLocation pipeline, PipelineCleanupRecord record) {
        super.processPendingPipelineCleanup(pipeline, record == null ? null : record.toPending());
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
    public ResourceManager getResourceManager() {
        return (ResourceManager) super.getResourceManager();
    }

    @Override
    public ResourceManager getInitializedResourceManager() {
        return (ResourceManager) super.getInitializedResourceManager();
    }
}
