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

package org.apache.seatunnel.core.starter.seatunnel;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.identity.EngineIdGenerator;
import org.apache.seatunnel.engine.cluster.membership.WorkerMember;
import org.apache.seatunnel.engine.cluster.membership.WorkerMembership;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.cluster.ClusterConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerVoter;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.protocol.CoordinatorClientProtocol;
import org.apache.seatunnel.engine.rpc.CoordinatorDirectory;
import org.apache.seatunnel.engine.rpc.GrpcRpcClient;
import org.apache.seatunnel.engine.server.CoordinatorHost;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.diagnostic.PendingDiagnosticsCollector;
import org.apache.seatunnel.engine.server.metrics.JobMetricsUtil;
import org.apache.seatunnel.engine.server.observability.RealtimeMetricsService;
import org.apache.seatunnel.engine.server.resourcemanager.resource.OverviewInfo;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.rest.RestNodeContext;
import org.apache.seatunnel.engine.server.rpc.CoordinatorRpc;
import org.apache.seatunnel.engine.server.trace.TaskMappingBuilder;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.Data;
import io.prometheus.client.Collector.MetricFamilySamples;

import java.util.Collection;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;

/**
 * {@link RestNodeContext} of a quorum controller.
 *
 * <p>The controller that currently leads the Raft group answers coordinator reads and commands
 * locally. A follower forwards them over the controller RPC surface; its own state stores only
 * contain what workers reported to it, so it never answers a coordinator read from them.
 */
@Experimental
final class QuorumRestNodeContext implements RestNodeContext {

    private final QuorumControllerNode node;
    private final SeaTunnelConfig seaTunnelConfig;
    private final Address localAddress;
    private final CoordinatorDirectory directory;
    private final GrpcRpcClient client;
    private final EngineIdGenerator idGenerator;
    private final WorkerMembership membership;
    private final java.util.function.LongSupplier generation;

    QuorumRestNodeContext(
            QuorumControllerNode node,
            SeaTunnelConfig seaTunnelConfig,
            Address localAddress,
            CoordinatorDirectory directory,
            GrpcRpcClient client,
            EngineIdGenerator idGenerator,
            WorkerMembership membership,
            java.util.function.LongSupplier generation) {
        this.node = node;
        this.seaTunnelConfig = seaTunnelConfig;
        this.localAddress = localAddress;
        this.directory = directory;
        this.client = client;
        this.idGenerator = idGenerator;
        this.membership = membership;
        this.generation = generation;
    }

    @Override
    public Address localAddress() {
        return localAddress;
    }

    @Override
    public Address masterAddress() {
        return directory
                .coordinatorAddress()
                .map(
                        address -> {
                            int separator = address.lastIndexOf(':');
                            if (separator <= 0 || separator == address.length() - 1) {
                                return null;
                            }
                            try {
                                return new Address(
                                        address.substring(0, separator),
                                        Integer.parseInt(address.substring(separator + 1)));
                            } catch (Exception e) {
                                return null;
                            }
                        })
                .orElse(null);
    }

    @Override
    public Collection<Address> memberAddresses() {
        // Controllers and workers are both cluster members. Only the leader answers REST among
        // the controllers, and a fan-out skips an address whose port cannot be resolved, so it is
        // safe to list every known member here.
        java.util.Set<Address> addresses = new java.util.LinkedHashSet<>();
        addresses.add(localAddress);
        Address master = masterAddress();
        if (master != null) {
            addresses.add(master);
        }
        ClusterConfig clusterConfig = seaTunnelConfig.getEngineConfig().getClusterConfig();
        ControllerConfig controller = clusterConfig.getController();
        for (ControllerVoter voter : controller.getVoters()) {
            try {
                addresses.add(new Address(voter.getHost(), controller.getRpcPort()));
            } catch (Exception ignored) {
                // An unresolvable voter is reported when the controller plane starts.
            }
        }
        for (WorkerMember worker : membership.members()) {
            try {
                String address = worker.getAddress();
                int separator = address.lastIndexOf(':');
                addresses.add(
                        new Address(
                                address.substring(0, separator),
                                Integer.parseInt(address.substring(separator + 1))));
            } catch (Exception ignored) {
                // A malformed registration is reported by the membership layer; a REST fan-out
                // must not fail because one address cannot be parsed.
            }
        }
        return addresses;
    }

    @Override
    public Map<String, String> localMemberTags() {
        return Collections.emptyMap();
    }

    @Override
    public void updateLocalTags(Map<String, String> tags) {
        throw new UnsupportedOperationException(
                "Worker tags are not supported on the quorum control plane yet; use the Hazelcast "
                        + "control plane to schedule jobs by tag");
    }

    @Override
    public int httpPort() {
        return node.getHttpPort();
    }

    @Override
    public boolean isHazelcast() {
        return false;
    }

    @Override
    public boolean isCoordinator() {
        return directory.isCoordinator();
    }

    @Override
    public SeaTunnelConfig seaTunnelConfig() {
        return seaTunnelConfig;
    }

    @Override
    public EngineStateStores stateStores() {
        return node.getEngineContext().getStateStores();
    }

    @Override
    public ClassLoaderService classLoaderService() {
        return node.getClassLoaderService();
    }

    @Override
    public CoordinatorHost coordinatorHost(boolean shouldBeMaster) {
        if (shouldBeMaster && !isCoordinator()) {
            return null;
        }
        return node;
    }

    @Override
    public TaskPayloadSerializer taskPayloadSerializer() {
        return node.getTaskPayloadSerializer();
    }

    @Override
    @SuppressWarnings("unchecked")
    public JobImmutableInformation deserializeJob(Data data) {
        return (JobImmutableInformation) taskPayloadSerializer().deserialize(data.toByteArray());
    }

    @Override
    public byte[] serializeJob(JobImmutableInformation job) {
        return taskPayloadSerializer().serialize(job);
    }

    @Override
    public long newJobId() {
        return idGenerator.newId();
    }

    @Override
    @SuppressWarnings("unchecked")
    public List<JobPipelineCheckpointData> checkpointData(long jobId, RestoreMode mode) {
        if (isCoordinator()) {
            CoordinatorHost host = coordinatorHost(true);
            if (host != null && host.getCheckpointService() != null) {
                return mode.isRestore()
                        ? host.getCheckpointService()
                                .getLatestCheckpointData(String.valueOf(jobId), mode)
                        : host.getCheckpointService()
                                .getLatestCheckpointData(String.valueOf(jobId));
            }
            return Collections.emptyList();
        }
        byte[] response =
                callCoordinator(
                        CoordinatorRpc.JOB_CHECKPOINT_DATA,
                        CoordinatorClientProtocol.encodeJobCheckpointDataRequest(
                                jobId, mode.getCode()));
        return CoordinatorClientProtocol.decodeJobCheckpointDataResponse(response);
    }

    @Override
    public int jobStatus(long jobId) {
        if (isCoordinator()) {
            return coordinatorService().getJobStatus(jobId).ordinal();
        }
        return CoordinatorClientProtocol.decodeJobStatusResponse(
                callCoordinator(
                        CoordinatorRpc.JOB_STATUS,
                        CoordinatorClientProtocol.encodeJobStatusRequest(jobId)));
    }

    @Override
    public boolean shouldShowAsRunningJob(long jobId) {
        if (isCoordinator()) {
            return coordinatorService().shouldShowAsRunningJob(jobId);
        }
        return !JobStatus.values()[jobStatus(jobId)].isEndState();
    }

    @Override
    public String jobMetricsJson(long jobId) {
        if (isCoordinator()) {
            return JobMetricsUtil.toJsonString(
                    coordinatorService().getJobMetrics(jobId).getMetrics());
        }
        return CoordinatorClientProtocol.decodeTextResponse(
                callCoordinator(
                        CoordinatorRpc.JOB_METRICS,
                        CoordinatorClientProtocol.encodeJobStatusRequest(jobId)));
    }

    @Override
    public String jobDiagnostics(long jobId) {
        if (isCoordinator()) {
            return org.apache.seatunnel.engine.server.diagnostic.JobRuntimeDiagnostics.build(
                            node, jobId)
                    .toString();
        }
        return CoordinatorClientProtocol.decodeTextResponse(
                callCoordinator(
                        CoordinatorRpc.JOB_DIAGNOSTICS,
                        CoordinatorClientProtocol.encodeJobStatusRequest(jobId)));
    }

    @Override
    public JobDAGInfo jobInfo(long jobId) {
        if (isCoordinator()) {
            return coordinatorService().getJobInfo(jobId);
        }
        return CoordinatorClientProtocol.decodeJobInfoResponse(
                callCoordinator(
                        CoordinatorRpc.JOB_INFO,
                        CoordinatorClientProtocol.encodeJobIdRequest(jobId)));
    }

    @Override
    public Object overview(Map<String, String> tags) {
        requireCoordinator("cluster overview");
        CoordinatorService service = coordinatorService();
        List<SlotProfile> assigned = service.getResourceManager().getAssignedSlots(tags);
        List<SlotProfile> unassigned = service.getResourceManager().getUnassignedSlots(tags);
        OverviewInfo overviewInfo = new OverviewInfo();
        overviewInfo.setTotalSlot(assigned.size() + unassigned.size());
        overviewInfo.setUnassignedSlot(unassigned.size());
        overviewInfo.setWorkers(service.getResourceManager().workerCount(tags));
        overviewInfo.setRunningJobs(
                stateStores().jobInfoStateStore().entrySet().stream()
                        .map(Map.Entry::getKey)
                        .filter(service::shouldShowAsRunningJob)
                        .count());
        overviewInfo.setFailedJobs(
                stateStores().finishedJobStateStore().values().stream()
                        .filter(
                                jobState ->
                                        jobState.getJobStatus()
                                                .name()
                                                .equals(JobStatus.FAILED.toString()))
                        .count());
        return overviewInfo;
    }

    @Override
    public Object pendingJobs(Map<String, String> tags, Long jobId, int limit) {
        requireCoordinator("pending job diagnostics");
        return coordinatorService().getPendingJobs(tags, jobId, limit);
    }

    @Override
    public String taskMappingJson(long jobId) {
        if (isCoordinator()) {
            return JsonUtils.toJsonString(TaskMappingBuilder.build(node, jobId));
        }
        return CoordinatorClientProtocol.decodeTextResponse(
                callCoordinator(
                        CoordinatorRpc.JOB_TASK_MAPPING,
                        CoordinatorClientProtocol.encodeJobStatusRequest(jobId)));
    }

    @Override
    public Object workerResources() {
        requireCoordinator("worker resource snapshot");
        return PendingDiagnosticsCollector.collectWorkerResourceSnapshot(
                coordinatorService().getResourceManager());
    }

    @Override
    public CompletableFuture<String> healthMetrics(Address address) {
        CompletableFuture<String> future = new CompletableFuture<>();
        future.completeExceptionally(
                new ClusterUnavailableException(
                        "Node health metrics are not collected on the quorum control plane yet; "
                                + "member "
                                + address
                                + " has no health endpoint"));
        return future;
    }

    @Override
    public int nodeHttpPort(Address address) {
        // Only the leader exposes the REST API on the quorum control plane; workers have no HTTP
        // listener. The REST port is not derivable from the engine RPC address either, because
        // the listener may bind a dynamic port, so the leader is asked for the port it bound.
        if (localAddress.equals(address)) {
            // Every controller binds its own listener; only the leader's port needs discovery.
            return node.getHttpPort();
        }
        Address master = masterAddress();
        if (master == null || !master.equals(address)) {
            throw new ClusterUnavailableException(
                    "The REST port of " + address + " cannot be discovered from this controller");
        }
        return CoordinatorRpc.decodeNodeHttpPortResponse(
                callCoordinator(
                        CoordinatorRpc.NODE_HTTP_PORT, CoordinatorRpc.encodeNodeHttpPortRequest()));
    }

    @Override
    public void cancelJob(long jobId, boolean force) {
        if (isCoordinator()) {
            if (force) {
                coordinatorService().stopJob(jobId);
            } else {
                coordinatorService().cancelJob(jobId);
            }
            return;
        }
        callCoordinator(
                CoordinatorRpc.CANCEL_JOB,
                CoordinatorClientProtocol.encodeCancelJobRequest(jobId, force));
    }

    @Override
    public void savePointJob(long jobId) {
        if (isCoordinator()) {
            coordinatorService().savePoint(jobId);
            return;
        }
        callCoordinator(
                CoordinatorRpc.SAVEPOINT_JOB, CoordinatorClientProtocol.encodeJobIdRequest(jobId));
    }

    @Override
    public void submitJob(JobImmutableInformation job) {
        byte[] payload = serializeJob(job);
        if (isCoordinator()) {
            coordinatorService()
                    .submitJob(job.getJobId(), payload, job.isStartWithSavePoint())
                    .join();
            return;
        }
        callCoordinator(
                CoordinatorRpc.SUBMIT_JOB,
                CoordinatorClientProtocol.encodeSubmitJobRequest(
                        job.getJobId(), payload, job.isStartWithSavePoint()));
    }

    @Override
    public Enumeration<MetricFamilySamples> metricFamilySamples() {
        return Collections.emptyEnumeration();
    }

    @Override
    public RealtimeMetricsService realtimeMetricsService() {
        return null;
    }

    private CoordinatorService coordinatorService() {
        CoordinatorService service = node.getCoordinatorService();
        if (service == null) {
            throw new ClusterUnavailableException(
                    "The job coordinator of this controller has not been assembled yet");
        }
        return service;
    }

    private void requireCoordinator(String operation) {
        if (!isCoordinator()) {
            throw new ClusterUnavailableException(
                    "This controller does not lead the quorum; "
                            + operation
                            + " must be read from the leader");
        }
    }

    private byte[] callCoordinator(
            org.apache.seatunnel.engine.cluster.rpc.RpcMethod method, byte[] payload) {
        try {
            return client.callCoordinator(method, generation.getAsLong(), payload);
        } catch (RuntimeException e) {
            throw new CompletionException(e);
        }
    }

    /** A snapshot of the local context's view, used by tests and diagnostics. */
    Map<String, String> describe() {
        Map<String, String> description = new HashMap<>();
        description.put("coordinator", String.valueOf(isCoordinator()));
        description.put("localAddress", String.valueOf(localAddress));
        description.put("httpPort", String.valueOf(httpPort()));
        return description;
    }
}
