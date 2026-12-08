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

package org.apache.seatunnel.engine.server.master;

import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.compat.hazelcast.HazelcastDeploymentPayloadCodec;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.checkpoint.JobCheckpointManager;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.hazelcast.HazelcastEngineStateStores;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.store.JobInfoStateStore;
import org.apache.seatunnel.engine.store.JobStateStore;
import org.apache.seatunnel.engine.store.SlotProfileStateStore;
import org.apache.seatunnel.engine.store.StateTimestampStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastJobStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastSlotProfileStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastStateTimestampStateStore;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import lombok.NonNull;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;

/** Job controller exposed to JVM callers compiled against the 3.1 engine server. */
public class JobMaster extends JobController {
    @Override
    public JobDAGInfo getJobDAGInfo() {
        return JobDAGInfo.from(super.getJobDAGInfo());
    }

    @Override
    public SlotProfile getOwnedSlotProfiles(TaskGroupLocation task) {
        return SlotProfile.forWire(super.getOwnedSlotProfiles(task));
    }

    public JobMaster(
            long jobId,
            byte[] deployment,
            ExecutorService executor,
            org.apache.seatunnel.engine.server.resourcemanager.WorkerResourceManager resources,
            JobHistory history,
            EngineStateStores stores,
            EngineConfig config,
            EngineMember member) {
        super(
                jobId,
                deployment,
                executor,
                resources,
                history,
                stores.jobStateStore(),
                stores.stateTimestampStateStore(),
                stores.slotProfileStateStore(),
                config,
                member);
    }

    public JobMaster(
            @NonNull Long jobId,
            @NonNull Data jobImmutableInformationData,
            @NonNull NodeEngine nodeEngine,
            @NonNull ExecutorService executorService,
            @NonNull ResourceManager resourceManager,
            @NonNull JobHistory jobHistoryService,
            @NonNull JobStateStore runningJobStateStore,
            @NonNull StateTimestampStateStore runningJobStateTimestampsStore,
            @NonNull SlotProfileStateStore<PipelineLocation, TaskGroupLocation, SlotAllocation>
                            ownedSlotProfilesStore,
            @NonNull JobInfoStateStore<JobInfo> runningJobInfoStore,
            EngineConfig engineConfig,
            EngineMember seaTunnelServer) {
        super(
                jobId,
                HazelcastDeploymentPayloadCodec.bytes(jobImmutableInformationData),
                executorService,
                resourceManager,
                jobHistoryService,
                runningJobStateStore,
                runningJobStateTimestampsStore,
                ownedSlotProfilesStore,
                engineConfig,
                seaTunnelServer);
    }

    @SuppressWarnings("unchecked")
    public JobMaster(
            Long jobId,
            Data deployment,
            NodeEngine node,
            ExecutorService executor,
            ResourceManager resources,
            JobHistoryService history,
            IMap states,
            IMap timestamps,
            IMap slots,
            IMap<Long, JobInfo> jobs,
            EngineConfig config,
            SeaTunnelServer member) {
        super(
                jobId,
                HazelcastDeploymentPayloadCodec.bytes(deployment),
                executor,
                resources,
                history,
                new HazelcastJobStateStore(states),
                new HazelcastStateTimestampStateStore(timestamps),
                new HazelcastSlotProfileStateStore<
                        PipelineLocation, TaskGroupLocation, SlotAllocation>(
                        slots, HazelcastEngineStateStores::wireSlots),
                config,
                member);
    }

    public Address queryTaskGroupAddress(TaskGroupLocation location) {
        return HazelcastMemberEndpoints.toAddress(queryTaskGroupEndpoint(location));
    }

    public List<RawJobMetrics> getCurrJobMetrics(Map<TaskGroupLocation, Address> locations) {
        Map<TaskGroupLocation, MemberEndpoint> workers = new HashMap<>();
        locations.forEach(
                (task, worker) -> {
                    if (worker != null) {
                        workers.put(task, HazelcastMemberEndpoints.toEndpoint(worker));
                    }
                });
        return fetchTaskMetrics(workers);
    }

    @Override
    protected JobCheckpointManager.Factory checkpointManagerFactory() {
        return CheckpointManager::new;
    }

    @Override
    public CheckpointManager getCheckpointManager() {
        return (CheckpointManager) super.getCheckpointManager();
    }

    @Override
    public JobImmutableInformation getJobImmutableInformation() {
        return JobImmutableInformation.forWire(super.getJobImmutableInformation());
    }

    @Override
    public ResourceManager getResourceManager() {
        return (ResourceManager) super.getResourceManager();
    }
}
