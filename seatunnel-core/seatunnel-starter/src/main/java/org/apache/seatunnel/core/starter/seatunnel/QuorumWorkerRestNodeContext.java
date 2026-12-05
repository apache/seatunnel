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
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.serialization.JavaTaskPayloadSerializer;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.cluster.ClusterConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerVoter;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.rpc.GrpcRpcClient;
import org.apache.seatunnel.engine.server.CoordinatorHost;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.observability.RealtimeMetricsService;
import org.apache.seatunnel.engine.server.rest.RestNodeContext;
import org.apache.seatunnel.engine.server.rpc.CoordinatorRpc;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.Data;
import io.prometheus.client.Collector.MetricFamilySamples;
import io.prometheus.client.CollectorRegistry;

import java.util.Collection;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionException;

/**
 * {@link RestNodeContext} of a quorum worker.
 *
 * <p>A worker exposes the node-local REST endpoints: its logs, thread dumps, logger levels and
 * local metric families. Requests that need the active coordinator are forwarded to the leader by
 * the REST forwarding filter, so the methods here refuse them with an actionable error instead of
 * answering from the worker's partial view.
 */
@Experimental
final class QuorumWorkerRestNodeContext implements RestNodeContext {

    private final QuorumWorkerNode node;
    private final SeaTunnelConfig seaTunnelConfig;
    private final Address localAddress;
    private final GrpcRpcClient client;
    private final java.util.function.LongSupplier generation;
    private final QuorumWorkerMembership membership;
    private final TaskPayloadSerializer serializer = new JavaTaskPayloadSerializer();

    QuorumWorkerRestNodeContext(
            QuorumWorkerNode node,
            SeaTunnelConfig seaTunnelConfig,
            Address localAddress,
            GrpcRpcClient client,
            java.util.function.LongSupplier generation,
            QuorumWorkerMembership membership) {
        this.node = node;
        this.seaTunnelConfig = seaTunnelConfig;
        this.localAddress = localAddress;
        this.client = client;
        this.generation = generation;
        this.membership = membership;
    }

    @Override
    public Address localAddress() {
        return localAddress;
    }

    @Override
    public Address masterAddress() {
        return parse(membership.getCoordinatorAddress());
    }

    @Override
    public Collection<Address> memberAddresses() {
        Set<Address> addresses = new LinkedHashSet<>();
        addresses.add(localAddress);
        Address master = masterAddress();
        if (master != null) {
            addresses.add(master);
        }
        // A worker knows the controller voter list from its own configuration; only the leader
        // answers REST among them, and an address without a listener is skipped when asked.
        ClusterConfig clusterConfig = seaTunnelConfig.getEngineConfig().getClusterConfig();
        ControllerConfig controller = clusterConfig.getController();
        for (ControllerVoter voter : controller.getVoters()) {
            Address address = parse(voter.getHost() + ":" + controller.getRpcPort());
            if (address != null) {
                addresses.add(address);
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
        return false;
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
        return null;
    }

    @Override
    public TaskPayloadSerializer taskPayloadSerializer() {
        return serializer;
    }

    @Override
    public JobImmutableInformation deserializeJob(Data data) {
        throw coordinatorOnly("decode a job description");
    }

    @Override
    public byte[] serializeJob(JobImmutableInformation job) {
        throw coordinatorOnly("serialize a job description");
    }

    @Override
    public long newJobId() {
        throw coordinatorOnly("allocate a job id");
    }

    @Override
    public List<JobPipelineCheckpointData> checkpointData(long jobId, RestoreMode mode) {
        throw coordinatorOnly("read checkpoint data");
    }

    @Override
    public int jobStatus(long jobId) {
        throw coordinatorOnly("read a job status");
    }

    @Override
    public boolean shouldShowAsRunningJob(long jobId) {
        throw coordinatorOnly("list a job");
    }

    @Override
    public String jobMetricsJson(long jobId) {
        throw coordinatorOnly("read job metrics");
    }

    @Override
    public String jobDiagnostics(long jobId) {
        throw coordinatorOnly("read job diagnostics");
    }

    @Override
    public JobDAGInfo jobInfo(long jobId) {
        throw coordinatorOnly("read a job DAG");
    }

    @Override
    public Object overview(Map<String, String> tags) {
        throw coordinatorOnly("read the cluster overview");
    }

    @Override
    public Object pendingJobs(Map<String, String> tags, Long jobId, int limit) {
        throw coordinatorOnly("read pending jobs");
    }

    @Override
    public String taskMappingJson(long jobId) {
        throw coordinatorOnly("read a task mapping");
    }

    @Override
    public Object workerResources() {
        throw coordinatorOnly("read the worker resource snapshot");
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
        if (localAddress.equals(address)) {
            return node.getHttpPort();
        }
        if (address.equals(masterAddress())) {
            try {
                return CoordinatorRpc.decodeNodeHttpPortResponse(
                        client.callCoordinator(
                                CoordinatorRpc.NODE_HTTP_PORT,
                                generation.getAsLong(),
                                CoordinatorRpc.encodeNodeHttpPortRequest()));
            } catch (RuntimeException e) {
                throw new CompletionException(e);
            }
        }
        throw new ClusterUnavailableException(
                "Only the quorum coordinator leader serves REST besides this worker; "
                        + address
                        + " has no HTTP endpoint");
    }

    @Override
    public void cancelJob(long jobId, boolean force) {
        throw coordinatorOnly("cancel a job");
    }

    @Override
    public void savePointJob(long jobId) {
        throw coordinatorOnly("trigger a savepoint");
    }

    @Override
    public void submitJob(JobImmutableInformation job) {
        throw coordinatorOnly("submit a job");
    }

    @Override
    public Enumeration<MetricFamilySamples> metricFamilySamples() {
        // The worker registers no engine collector of its own; expose the JVM-wide families so a
        // scrape of this worker still reports the process metrics it registered.
        return CollectorRegistry.defaultRegistry.metricFamilySamples();
    }

    @Override
    public RealtimeMetricsService realtimeMetricsService() {
        return null;
    }

    private static Address parse(String hostAndPort) {
        if (hostAndPort == null) {
            return null;
        }
        int separator = hostAndPort.lastIndexOf(':');
        if (separator <= 0 || separator == hostAndPort.length() - 1) {
            return null;
        }
        try {
            return new Address(
                    hostAndPort.substring(0, separator),
                    Integer.parseInt(hostAndPort.substring(separator + 1)));
        } catch (Exception e) {
            return null;
        }
    }

    private static ClusterUnavailableException coordinatorOnly(String operation) {
        return new ClusterUnavailableException(
                "A quorum worker cannot "
                        + operation
                        + "; the REST forwarding filter sends coordinator requests to the leader");
    }
}
