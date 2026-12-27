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

package org.apache.seatunnel.engine.server.rest;

import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastEngineIdGenerator;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.CoordinatorHost;
import org.apache.seatunnel.engine.server.NodeExtension;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoresAccess;
import org.apache.seatunnel.engine.server.observability.RealtimeMetricsService;
import org.apache.seatunnel.engine.server.operation.CancelJobOperation;
import org.apache.seatunnel.engine.server.operation.GetClusterHealthMetricsOperation;
import org.apache.seatunnel.engine.server.operation.GetJobCheckpointOperation;
import org.apache.seatunnel.engine.server.operation.GetJobDiagnosticsOperation;
import org.apache.seatunnel.engine.server.operation.GetJobInfoOperation;
import org.apache.seatunnel.engine.server.operation.GetJobMetricsOperation;
import org.apache.seatunnel.engine.server.operation.GetJobStatusOperation;
import org.apache.seatunnel.engine.server.operation.GetJobTaskMappingOperation;
import org.apache.seatunnel.engine.server.operation.GetNodeHttpPortOperation;
import org.apache.seatunnel.engine.server.operation.SavePointJobOperation;
import org.apache.seatunnel.engine.server.operation.SubmitJobOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.GetOverviewOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.GetPendingJobsOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.GetWorkerResourcesOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.cluster.impl.MemberImpl;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.spi.impl.NodeEngineImpl;
import io.prometheus.client.Collector.MetricFamilySamples;

import java.util.Collection;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** {@link RestNodeContext} of a Hazelcast member; behaviour is unchanged from the old services. */
public final class HazelcastRestNodeContext implements RestNodeContext {

    private final NodeEngineImpl nodeEngine;

    private HazelcastRestNodeContext(NodeEngineImpl nodeEngine) {
        this.nodeEngine = nodeEngine;
    }

    /**
     * Creates the context of a Hazelcast member.
     *
     * @param nodeEngine node engine the REST layer should use
     * @return the context
     */
    public static HazelcastRestNodeContext of(NodeEngineImpl nodeEngine) {
        return new HazelcastRestNodeContext(nodeEngine);
    }

    /** @return the node engine this context serves */
    public NodeEngineImpl nodeEngine() {
        return nodeEngine;
    }

    private SeaTunnelServer server() {
        SeaTunnelServer server = null;
        try {
            com.hazelcast.instance.impl.NodeExtension nodeExtension =
                    nodeEngine.getNode().getNodeExtension();
            if (nodeExtension instanceof NodeExtension) {
                server = ((NodeExtension) nodeExtension).getSeaTunnelServer();
            }
        } catch (Throwable ignored) {
            // A node that is still starting has no extension yet.
        }
        if (server == null) {
            try {
                Map<String, Object> extensionServices =
                        nodeEngine.getNode().getNodeExtension().createExtensionServices();
                server = (SeaTunnelServer) extensionServices.get(Constant.SEATUNNEL_SERVICE_NAME);
            } catch (Throwable ignored) {
                // Mocked node engines in unit tests have no extension services.
            }
        }
        return server;
    }

    @Override
    public Address localAddress() {
        return nodeEngine.getThisAddress();
    }

    @Override
    public Address masterAddress() {
        return nodeEngine.getMasterAddress();
    }

    @Override
    public Collection<Address> memberAddresses() {
        return nodeEngine.getClusterService().getMembers().stream()
                .map(Member::getAddress)
                .collect(Collectors.toList());
    }

    @Override
    public Map<String, String> localMemberTags() {
        return new HashMap<>(nodeEngine.getLocalMember().getAttributes());
    }

    @Override
    public void updateLocalTags(Map<String, String> tags) {
        ((MemberImpl) nodeEngine.getLocalMember()).updateAttribute(tags);
    }

    @Override
    public int httpPort() {
        SeaTunnelServer server = server();
        return server == null ? -1 : server.getHttpPort();
    }

    @Override
    public boolean isHazelcast() {
        return true;
    }

    @Override
    public boolean isCoordinator() {
        return coordinatorHost(true) != null;
    }

    @Override
    public SeaTunnelConfig seaTunnelConfig() {
        SeaTunnelServer server = server();
        return server == null ? null : server.getSeaTunnelConfig();
    }

    @Override
    public EngineStateStores stateStores() {
        return EngineStateStoresAccess.fromNodeEngine(nodeEngine);
    }

    @Override
    public ClassLoaderService classLoaderService() {
        CoordinatorHost host = coordinatorHost(false);
        return host == null ? null : host.getClassLoaderService();
    }

    @Override
    public CoordinatorHost coordinatorHost(boolean shouldBeMaster) {
        SeaTunnelServer server = server();
        if (server == null) {
            return null;
        }
        if (shouldBeMaster && !server.isMasterNode()) {
            return null;
        }
        return server;
    }

    @Override
    public TaskPayloadSerializer taskPayloadSerializer() {
        SeaTunnelServer server = server();
        return server == null ? null : server.getTaskPayloadSerializer();
    }

    @Override
    public JobImmutableInformation deserializeJob(Data data) {
        return nodeEngine.getSerializationService().toObject(data);
    }

    @Override
    public JobBasicMetadata decodeJobBasicMetadata(Data data) {
        try {
            com.hazelcast.internal.serialization.InternalSerializationService serializationService =
                    (com.hazelcast.internal.serialization.InternalSerializationService)
                            nodeEngine.getSerializationService();
            com.hazelcast.internal.nio.BufferObjectDataInput in =
                    serializationService.createObjectDataInput(data);
            // IdentifiedDataSerializable header: factoryId + classId.
            in.readInt();
            in.readInt();
            in.readLong(); // jobId
            String jobName = in.readString();
            in.readBoolean(); // isStartWithSavePoint
            long createTime = in.readLong();
            return new JobBasicMetadata(jobName, createTime);
        } catch (Throwable ignored) {
            return null;
        }
    }

    @Override
    public byte[] serializeJob(JobImmutableInformation job) {
        return nodeEngine.getSerializationService().toData(job).toByteArray();
    }

    @Override
    public long newJobId() {
        return new HazelcastEngineIdGenerator(nodeEngine.getHazelcastInstance()).newId();
    }

    @Override
    @SuppressWarnings("unchecked")
    public List<JobPipelineCheckpointData> checkpointData(long jobId, RestoreMode mode) {
        SeaTunnelServer server = server();
        if (server != null && server.isMasterNode() && server.getCheckpointService() != null) {
            return server.getCheckpointService()
                    .getLatestCheckpointData(String.valueOf(jobId), mode);
        }
        Object response =
                NodeEngineUtil.sendOperationToMasterNode(
                                nodeEngine, new GetJobCheckpointOperation(jobId, mode))
                        .join();
        if (response == null) {
            return Collections.emptyList();
        }
        if (response instanceof Data) {
            return (List<JobPipelineCheckpointData>)
                    nodeEngine.getSerializationService().toObject((Data) response);
        }
        return (List<JobPipelineCheckpointData>) response;
    }

    @Override
    public int jobStatus(long jobId) {
        return (int)
                NodeEngineUtil.sendOperationToMasterNode(
                                nodeEngine, new GetJobStatusOperation(jobId))
                        .join();
    }

    @Override
    public boolean shouldShowAsRunningJob(long jobId) {
        CoordinatorHost host = coordinatorHost(true);
        if (host != null) {
            return host.getCoordinatorService().shouldShowAsRunningJob(jobId);
        }
        int ordinal =
                (int)
                        NodeEngineUtil.sendOperationToMasterNode(
                                        nodeEngine, new GetJobStatusOperation(jobId))
                                .join();
        return !org.apache.seatunnel.engine.common.job.JobStatus.values()[ordinal].isEndState();
    }

    @Override
    public String jobMetricsJson(long jobId) {
        return (String)
                NodeEngineUtil.sendOperationToMasterNode(
                                nodeEngine, new GetJobMetricsOperation(jobId))
                        .join();
    }

    @Override
    public String jobDiagnostics(long jobId) {
        return (String)
                NodeEngineUtil.sendOperationToMasterNode(
                                nodeEngine, new GetJobDiagnosticsOperation(jobId))
                        .join();
    }

    @Override
    public JobDAGInfo jobInfo(long jobId) {
        Object response =
                NodeEngineUtil.sendOperationToMasterNode(nodeEngine, new GetJobInfoOperation(jobId))
                        .join();
        if (response == null) {
            return null;
        }
        if (response instanceof JobDAGInfo) {
            return (JobDAGInfo) response;
        }
        return nodeEngine.getSerializationService().toObject((Data) response);
    }

    @Override
    public Object overview(Map<String, String> tags) {
        CoordinatorHost host = coordinatorHost(true);
        if (host == null) {
            if (masterAddress() == null) {
                return new org.apache.seatunnel.engine.server.resourcemanager.resource
                        .OverviewInfo();
            }
            return NodeEngineUtil.sendOperationToMasterNode(
                            nodeEngine, new GetOverviewOperation(tags))
                    .join();
        }
        return GetOverviewOperation.getOverviewInfo((SeaTunnelServer) host, nodeEngine, tags);
    }

    @Override
    public Object pendingJobs(Map<String, String> tags, Long jobId, int limit) {
        CoordinatorHost host = coordinatorHost(true);
        if (host == null) {
            return NodeEngineUtil.sendOperationToMasterNode(
                            nodeEngine, new GetPendingJobsOperation(tags, jobId, limit))
                    .join();
        }
        return host.getCoordinatorService().getPendingJobs(tags, jobId, limit);
    }

    @Override
    public String taskMappingJson(long jobId) {
        CoordinatorHost host = coordinatorHost(true);
        if (host == null) {
            return (String)
                    NodeEngineUtil.sendOperationToMasterNode(
                                    nodeEngine, new GetJobTaskMappingOperation(jobId))
                            .join();
        }
        return org.apache.seatunnel.common.utils.JsonUtils.toJsonString(
                org.apache.seatunnel.engine.server.trace.TaskMappingBuilder.build(
                        (SeaTunnelServer) host, jobId));
    }

    @Override
    public Object workerResources() {
        CoordinatorHost host = coordinatorHost(true);
        if (host != null) {
            return GetWorkerResourcesOperation.getWorkerResourceSnapshot((SeaTunnelServer) host);
        }
        Address master = masterAddress();
        if (master == null) {
            return new org.apache.seatunnel.engine.server.diagnostic.WorkerResourceSnapshot(
                    false, System.currentTimeMillis(), Collections.emptyList());
        }
        return NodeEngineUtil.sendOperationToMemberNode(
                        nodeEngine, new GetWorkerResourcesOperation(), master)
                .join();
    }

    @Override
    public CompletableFuture<String> healthMetrics(Address address) {
        CompletableFuture<String> result = new CompletableFuture<>();
        NodeEngineUtil.sendOperationToMemberNode(
                        nodeEngine, new GetClusterHealthMetricsOperation(), address)
                .thenApply(response -> (String) response)
                .whenComplete(
                        (value, error) -> {
                            if (error == null) {
                                result.complete(value);
                            } else {
                                result.completeExceptionally(error);
                            }
                        });
        return result;
    }

    @Override
    public int nodeHttpPort(Address address) {
        return (int)
                NodeEngineUtil.sendOperationToMemberNode(
                                nodeEngine, new GetNodeHttpPortOperation(), address)
                        .join();
    }

    @Override
    public void cancelJob(long jobId, boolean force) {
        CoordinatorHost host = coordinatorHost(true);
        if (host != null) {
            if (force) {
                host.getCoordinatorService().stopJob(jobId);
            } else {
                host.getCoordinatorService().cancelJob(jobId);
            }
            return;
        }
        NodeEngineUtil.sendOperationToMasterNode(nodeEngine, new CancelJobOperation(jobId, force))
                .join();
    }

    @Override
    public void savePointJob(long jobId) {
        CoordinatorHost host = coordinatorHost(true);
        if (host != null) {
            host.getCoordinatorService().savePoint(jobId);
            return;
        }
        NodeEngineUtil.sendOperationToMasterNode(nodeEngine, new SavePointJobOperation(jobId))
                .join();
    }

    @Override
    public void submitJob(JobImmutableInformation job) {
        CoordinatorHost host = coordinatorHost(true);
        if (host != null) {
            host.getCoordinatorService()
                    .submitJob(job.getJobId(), serializeJob(job), job.isStartWithSavePoint())
                    .join();
            return;
        }
        NodeEngineUtil.sendOperationToMasterNode(
                        nodeEngine,
                        new SubmitJobOperation(
                                job.getJobId(), nodeEngine.toData(job), job.isStartWithSavePoint()))
                .join();
    }

    @Override
    public Enumeration<MetricFamilySamples> metricFamilySamples() {
        com.hazelcast.instance.impl.NodeExtension extension =
                nodeEngine.getNode().getNodeExtension();
        return ((NodeExtension) extension).getMetricFamilySamples();
    }

    @Override
    public RealtimeMetricsService realtimeMetricsService() {
        SeaTunnelServer server = server();
        return server == null ? null : server.getRealtimeMetricsService();
    }
}
