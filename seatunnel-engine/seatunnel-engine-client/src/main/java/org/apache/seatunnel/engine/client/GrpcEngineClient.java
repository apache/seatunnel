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

package org.apache.seatunnel.engine.client;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.common.config.EngineClientConfig;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.EngineJobPayloadSerializer;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.protocol.CoordinatorClientProtocol;
import org.apache.seatunnel.engine.rpc.CoordinatorDirectory;
import org.apache.seatunnel.engine.rpc.GrpcRpcClient;
import org.apache.seatunnel.engine.rpc.HandshakeResponse;
import org.apache.seatunnel.engine.rpc.NodeRole;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URL;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * {@link EngineClient} over the engine's own control-plane protocol.
 *
 * <p>This is the transport used against a cluster whose {@code cluster.backend} is {@code raft}.
 * Calls go to whichever controller currently leads the metadata group; a follower answers with the
 * coordinator's address and the transport follows it, so a coordinator switch does not require the
 * client to be reconfigured.
 *
 * <p>The client discovers the cluster id from the configured controllers. It holds no Hazelcast
 * client and no member view: the controller list in the configuration is the whole discovery
 * information it needs.
 */
@Experimental
public class GrpcEngineClient implements EngineClient {

    private static final Logger LOG = LoggerFactory.getLogger(GrpcEngineClient.class);

    private static final long WAIT_POLL_INTERVAL_MILLIS = 500L;

    private final EngineClientConfig config;
    private final TaskPayloadSerializer payloadSerializer = new EngineJobPayloadSerializer();
    private final ClientCoordinatorDirectory directory = new ClientCoordinatorDirectory();
    private final ExecutorService waitExecutor =
            Executors.newSingleThreadExecutor(
                    runnable -> {
                        Thread thread = new Thread(runnable, "seatunnel-client-wait");
                        thread.setDaemon(true);
                        return thread;
                    });

    private volatile GrpcRpcClient rpcClient;
    private volatile String clusterId;

    public GrpcEngineClient(EngineClientConfig config) {
        this.config = config;
        if (config.getControllers() == null || config.getControllers().isEmpty()) {
            throw new IllegalArgumentException(
                    "At least one controller endpoint is required to reach a cluster on the engine "
                            + "control plane; set seatunnel.engine.cluster.controller.voters");
        }
    }

    @Override
    public long getNewJobId() {
        return CoordinatorClientProtocol.decodeNewJobIdResponse(
                call(
                        CoordinatorClientProtocol.NEW_JOB_ID,
                        CoordinatorClientProtocol.encodeEmptyRequest()));
    }

    @Override
    public JobImmutableInformation createJobImmutableInformation(
            long jobId,
            String jobName,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            LogicalDag logicalDag,
            List<URL> jarUrls,
            List<ConnectorJarIdentifier> connectorJarIdentifiers) {
        return new JobImmutableInformation(
                jobId,
                jobName,
                restoreMode,
                restoreSourceJobId,
                payloadSerializer,
                logicalDag,
                jarUrls,
                connectorJarIdentifiers);
    }

    @Override
    public void submitJob(JobImmutableInformation jobImmutableInformation) {
        byte[] bytes = payloadSerializer.serialize(jobImmutableInformation);
        call(
                CoordinatorClientProtocol.SUBMIT_JOB,
                CoordinatorClientProtocol.encodeSubmitJobRequest(
                        jobImmutableInformation.getJobId(),
                        bytes,
                        jobImmutableInformation.isStartWithSavePoint()));
    }

    @Override
    public PassiveCompletableFuture<JobResult> waitForJobComplete(long jobId) {
        CompletableFuture<JobResult> future = new CompletableFuture<>();
        waitExecutor.submit(
                () -> {
                    try {
                        JobStatus status = getJobStatus(jobId);
                        while (!status.isEndState()) {
                            Thread.sleep(WAIT_POLL_INTERVAL_MILLIS);
                            status = getJobStatus(jobId);
                        }
                        future.complete(
                                CoordinatorClientProtocol.decodeJobResultResponse(
                                        call(
                                                CoordinatorClientProtocol.JOB_RESULT,
                                                CoordinatorClientProtocol.encodeJobIdRequest(
                                                        jobId))));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        future.completeExceptionally(e);
                    } catch (RuntimeException e) {
                        future.completeExceptionally(e);
                    }
                });
        return new PassiveCompletableFuture<>(future);
    }

    @Override
    public void cancelJob(long jobId, boolean force) {
        call(
                CoordinatorClientProtocol.CANCEL_JOB,
                CoordinatorClientProtocol.encodeCancelJobRequest(jobId, force));
    }

    @Override
    public void savePointJob(long jobId) {
        call(
                CoordinatorClientProtocol.SAVEPOINT_JOB,
                CoordinatorClientProtocol.encodeJobIdRequest(jobId));
    }

    @Override
    public JobStatus getJobStatus(long jobId) {
        int ordinal =
                CoordinatorClientProtocol.decodeJobStatusResponse(
                        call(
                                CoordinatorClientProtocol.JOB_STATUS,
                                CoordinatorClientProtocol.encodeJobStatusRequest(jobId)));
        return JobStatus.values()[ordinal];
    }

    @Override
    public String getJobDetailStatus(long jobId) {
        return CoordinatorClientProtocol.decodeTextResponse(
                call(
                        CoordinatorClientProtocol.JOB_DETAIL_STATUS,
                        CoordinatorClientProtocol.encodeJobDetailStatusRequest(jobId)));
    }

    @Override
    public String getAllJobStatus() {
        return CoordinatorClientProtocol.decodeTextResponse(
                call(
                        CoordinatorClientProtocol.JOB_HISTORY,
                        CoordinatorClientProtocol.encodeEmptyRequest()));
    }

    @Override
    public String getJobMetrics(long jobId) {
        return CoordinatorClientProtocol.decodeTextResponse(
                call(
                        CoordinatorClientProtocol.JOB_METRICS,
                        CoordinatorClientProtocol.encodeJobStatusRequest(jobId)));
    }

    @Override
    public String getRunningJobMetrics() {
        return CoordinatorClientProtocol.decodeTextResponse(
                call(
                        CoordinatorClientProtocol.RUNNING_JOB_METRICS,
                        CoordinatorClientProtocol.encodeEmptyRequest()));
    }

    @Override
    public JobDAGInfo getJobInfo(long jobId) {
        return CoordinatorClientProtocol.decodeJobInfoResponse(
                call(
                        CoordinatorClientProtocol.JOB_INFO,
                        CoordinatorClientProtocol.encodeJobIdRequest(jobId)));
    }

    @Override
    public List<JobPipelineCheckpointData> getCheckpointData(long jobId, RestoreMode restoreMode) {
        return CoordinatorClientProtocol.decodeJobCheckpointDataResponse(
                call(
                        CoordinatorClientProtocol.JOB_CHECKPOINT_DATA,
                        CoordinatorClientProtocol.encodeJobCheckpointDataRequest(
                                jobId, restoreMode.getCode())));
    }

    @Override
    public CheckpointOverview getCheckpointOverview(long jobId) {
        return CoordinatorClientProtocol.decodeCheckpointOverviewResponse(
                call(
                        CoordinatorClientProtocol.CHECKPOINT_OVERVIEW,
                        CoordinatorClientProtocol.encodeJobIdRequest(jobId)));
    }

    @Override
    public List<CheckpointHistoryEntry> getCheckpointHistory(
            long jobId, Integer pipelineId, int limit, CheckpointStatus status) {
        return CoordinatorClientProtocol.decodeCheckpointHistoryResponse(
                call(
                        CoordinatorClientProtocol.CHECKPOINT_HISTORY,
                        CoordinatorClientProtocol.encodeCheckpointHistoryRequest(
                                jobId,
                                pipelineId == null ? -1 : pipelineId,
                                limit,
                                status == null ? -1 : status.ordinal())));
    }

    @Override
    public ConnectorJarIdentifier uploadConnectorJar(long jobId, ConnectorJar connectorJar) {
        return CoordinatorClientProtocol.decodeUploadConnectorJarResponse(
                call(
                        CoordinatorClientProtocol.UPLOAD_CONNECTOR_JAR,
                        CoordinatorClientProtocol.encodeUploadConnectorJarRequest(
                                jobId, connectorJar)));
    }

    @Override
    public String printMessageToMaster(String message) {
        return CoordinatorClientProtocol.decodeTextResponse(
                call(
                        CoordinatorClientProtocol.PRINT_MESSAGE,
                        CoordinatorClientProtocol.encodeMessageRequest(message)));
    }

    @Override
    public Map<String, String> getClusterHealthMetrics() {
        Map<String, String> metrics = new LinkedHashMap<>();
        String coordinator = coordinatorAddress();
        if (coordinator != null) {
            metrics.put(coordinator, getHealthMetrics(coordinator));
        }
        return metrics;
    }

    @Override
    public String getHealthMetrics(String address) {
        String coordinator = coordinatorAddress();
        if (coordinator == null) {
            throw new ClusterUnavailableException(
                    "No coordinator is known yet; retry once one is elected");
        }
        if (!coordinator.equals(address)) {
            throw new IllegalArgumentException(
                    "Node with address "
                            + address
                            + " is not the coordinator; the engine control plane reports health "
                            + "metrics of the coordinator "
                            + coordinator);
        }
        return CoordinatorClientProtocol.decodeTextResponse(
                call(
                        CoordinatorClientProtocol.HEALTH_METRICS,
                        CoordinatorClientProtocol.encodeEmptyRequest()));
    }

    @Override
    public Logger getLogger(Class<?> clazz) {
        return LoggerFactory.getLogger(clazz);
    }

    @Override
    public void close() {
        waitExecutor.shutdownNow();
        GrpcRpcClient client = rpcClient;
        if (client != null) {
            client.close();
        }
    }

    /** @return the cluster id discovered from the controllers, or {@code null} before discovery */
    public String getClusterId() {
        return clusterId;
    }

    private byte[] call(RpcMethod method, byte[] payload) {
        ClusterUnavailableException last = null;
        for (int attempt = 0; attempt < 2; attempt++) {
            try {
                connect();
                refreshCoordinatorIfUnknown();
                return rpcClient.callCoordinator(method, 0L, payload);
            } catch (ClusterUnavailableException e) {
                last = e;
                // The coordinator may have moved or the cached connection may point at a node that
                // is gone; discover again and retry once before surfacing the failure.
                reset();
            }
        }
        throw last;
    }

    private synchronized void connect() {
        if (rpcClient != null) {
            return;
        }
        ClusterUnavailableException failure = null;
        for (String controller : config.getControllers()) {
            try (GrpcRpcClient probe = probeClient()) {
                HandshakeResponse response = probe.discover(controller);
                if (response.getClusterId() == null || response.getClusterId().isEmpty()) {
                    continue;
                }
                clusterId = response.getClusterId();
                directory.setAddress(response.getCoordinatorAddress());
                rpcClient =
                        GrpcRpcClient.builder()
                                .setClusterId(clusterId)
                                .setRole(NodeRole.CLIENT)
                                .setCoordinatorDirectory(directory)
                                .setCallTimeoutMillis(config.getCallTimeoutMillis())
                                .setMaxInboundMessageBytes(config.getMaxMessageBytes())
                                .build();
                return;
            } catch (RuntimeException e) {
                LOG.debug("Controller {} is not reachable during discovery", controller, e);
                failure =
                        e instanceof ClusterUnavailableException
                                ? (ClusterUnavailableException) e
                                : new ClusterUnavailableException(
                                        "Cannot reach controller " + controller, e);
            }
        }
        throw failure != null
                ? failure
                : new ClusterUnavailableException(
                        "No controller answered discovery; configured controllers: "
                                + config.getControllers());
    }

    private void refreshCoordinatorIfUnknown() {
        if (directory.coordinatorAddress() != null) {
            return;
        }
        ClusterUnavailableException failure = null;
        for (String controller : config.getControllers()) {
            try {
                HandshakeResponse response = rpcClient.handshake(controller);
                if (response.getCoordinatorAddress() != null) {
                    directory.setAddress(response.getCoordinatorAddress());
                    return;
                }
            } catch (RuntimeException e) {
                failure =
                        e instanceof ClusterUnavailableException
                                ? (ClusterUnavailableException) e
                                : new ClusterUnavailableException(
                                        "Cannot reach controller " + controller, e);
            }
        }
        if (failure != null) {
            throw failure;
        }
        throw new ClusterUnavailableException(
                "No coordinator is ready yet; the controllers are reachable but have not elected "
                        + "a leader");
    }

    private String coordinatorAddress() {
        try {
            connect();
            refreshCoordinatorIfUnknown();
            return directory.coordinatorAddress().orElse(null);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private GrpcRpcClient probeClient() {
        return GrpcRpcClient.builder()
                .setClusterId("")
                .setRole(NodeRole.CLIENT)
                .setCoordinatorDirectory(new ClientCoordinatorDirectory())
                .setCallTimeoutMillis(config.getCallTimeoutMillis())
                .setMaxInboundMessageBytes(config.getMaxMessageBytes())
                .build();
    }

    private synchronized void reset() {
        GrpcRpcClient client = rpcClient;
        rpcClient = null;
        directory.setAddress(null);
        if (client != null) {
            client.close();
        }
    }

    /** Directory of a client: it follows the coordinator the controllers report. */
    static final class ClientCoordinatorDirectory implements CoordinatorDirectory {

        private volatile String address;

        void setAddress(String address) {
            this.address = address;
        }

        @Override
        public boolean isCoordinator() {
            return false;
        }

        @Override
        public Optional<String> coordinatorAddress() {
            return Optional.ofNullable(address);
        }
    }
}
