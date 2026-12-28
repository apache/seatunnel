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

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelCancelJobCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetCheckpointHistoryCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetCheckpointOverviewCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetClusterHealthMetricsCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetJobCheckpointCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetJobDetailStatusCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetJobInfoCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetJobMetricsCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetJobStatusCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetRunningJobMetricsCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelListJobStatusCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelPrintMessageCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelSavePointJobCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelSubmitJobCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelUploadConnectorJarCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelWaitForJobCompleteCodec;

import org.slf4j.Logger;

import com.hazelcast.client.impl.protocol.ClientMessage;
import com.hazelcast.cluster.Member;
import lombok.NonNull;

import java.net.URL;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * {@link EngineClient} over the Hazelcast client protocol.
 *
 * <p>This is the transport used against a cluster whose {@code cluster.backend} is {@code
 * hazelcast}. The business calls are the same ones the quorum transport serves; only the wire form
 * and the way the coordinator is found differ.
 */
public class HazelcastEngineClient implements EngineClient {

    private final SeaTunnelHazelcastClient hazelcastClient;

    public HazelcastEngineClient(@NonNull SeaTunnelHazelcastClient hazelcastClient) {
        this.hazelcastClient = hazelcastClient;
    }

    /** @return the Hazelcast client this transport wraps */
    public SeaTunnelHazelcastClient getHazelcastClient() {
        return hazelcastClient;
    }

    @Override
    public long getNewJobId() {
        return hazelcastClient
                .getHazelcastInstance()
                .getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME)
                .newId();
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
                hazelcastClient.getSerializationService(),
                logicalDag,
                jarUrls,
                connectorJarIdentifiers);
    }

    @Override
    public void submitJob(JobImmutableInformation jobImmutableInformation) {
        ClientMessage request =
                SeaTunnelSubmitJobCodec.encodeRequest(
                        jobImmutableInformation.getJobId(),
                        hazelcastClient.getSerializationService().toData(jobImmutableInformation),
                        jobImmutableInformation.isStartWithSavePoint());
        hazelcastClient.requestOnMasterAndGetCompletableFuture(request).join();
    }

    @Override
    public PassiveCompletableFuture<JobResult> waitForJobComplete(long jobId) {
        return new PassiveCompletableFuture<>(
                hazelcastClient
                        .requestOnMasterAndGetCompletableFuture(
                                SeaTunnelWaitForJobCompleteCodec.encodeRequest(jobId),
                                SeaTunnelWaitForJobCompleteCodec::decodeResponse)
                        .thenApply(
                                jobResult ->
                                        hazelcastClient
                                                .getSerializationService()
                                                .toObject(jobResult)));
    }

    @Override
    public void cancelJob(long jobId, boolean force) {
        hazelcastClient
                .requestOnMasterAndGetCompletableFuture(
                        SeaTunnelCancelJobCodec.encodeRequest(jobId, force))
                .join();
    }

    @Override
    public void savePointJob(long jobId) {
        hazelcastClient
                .requestOnMasterAndGetCompletableFuture(
                        SeaTunnelSavePointJobCodec.encodeRequest(jobId))
                .join();
    }

    @Override
    public JobStatus getJobStatus(long jobId) {
        int jobStatusOrdinal =
                hazelcastClient.requestOnMasterAndDecodeResponse(
                        SeaTunnelGetJobStatusCodec.encodeRequest(jobId),
                        SeaTunnelGetJobStatusCodec::decodeResponse);
        return JobStatus.values()[jobStatusOrdinal];
    }

    @Override
    public String getJobDetailStatus(long jobId) {
        return hazelcastClient.requestOnMasterAndDecodeResponse(
                SeaTunnelGetJobDetailStatusCodec.encodeRequest(jobId),
                SeaTunnelGetJobDetailStatusCodec::decodeResponse);
    }

    @Override
    public String getAllJobStatus() {
        return hazelcastClient.requestOnMasterAndDecodeResponse(
                SeaTunnelListJobStatusCodec.encodeRequest(),
                SeaTunnelListJobStatusCodec::decodeResponse);
    }

    @Override
    public String getJobMetrics(long jobId) {
        return hazelcastClient.requestOnMasterAndDecodeResponse(
                SeaTunnelGetJobMetricsCodec.encodeRequest(jobId),
                SeaTunnelGetJobMetricsCodec::decodeResponse);
    }

    @Override
    public String getRunningJobMetrics() {
        return hazelcastClient.requestOnMasterAndDecodeResponse(
                SeaTunnelGetRunningJobMetricsCodec.encodeRequest(),
                SeaTunnelGetRunningJobMetricsCodec::decodeResponse);
    }

    @Override
    public JobDAGInfo getJobInfo(long jobId) {
        return hazelcastClient
                .getSerializationService()
                .toObject(
                        hazelcastClient.requestOnMasterAndDecodeResponse(
                                SeaTunnelGetJobInfoCodec.encodeRequest(jobId),
                                SeaTunnelGetJobInfoCodec::decodeResponse));
    }

    @Override
    public List<JobPipelineCheckpointData> getCheckpointData(long jobId, RestoreMode restoreMode) {
        return hazelcastClient
                .getSerializationService()
                .toObject(
                        hazelcastClient.requestOnMasterAndDecodeResponse(
                                SeaTunnelGetJobCheckpointCodec.encodeRequest(
                                        jobId, restoreMode.getCode()),
                                SeaTunnelGetJobCheckpointCodec::decodeResponse));
    }

    @Override
    public CheckpointOverview getCheckpointOverview(long jobId) {
        return hazelcastClient
                .getSerializationService()
                .toObject(
                        hazelcastClient.requestOnMasterAndDecodeResponse(
                                SeaTunnelGetCheckpointOverviewCodec.encodeRequest(jobId),
                                SeaTunnelGetCheckpointOverviewCodec::decodeResponse));
    }

    @Override
    public List<CheckpointHistoryEntry> getCheckpointHistory(
            long jobId, Integer pipelineId, int limit, CheckpointStatus status) {
        List<CheckpointHistoryEntry> history =
                hazelcastClient
                        .getSerializationService()
                        .toObject(
                                hazelcastClient.requestOnMasterAndDecodeResponse(
                                        SeaTunnelGetCheckpointHistoryCodec.encodeRequest(
                                                jobId,
                                                pipelineId,
                                                limit,
                                                status == null ? -1 : status.ordinal()),
                                        SeaTunnelGetCheckpointHistoryCodec::decodeResponse));
        return history == null ? java.util.Collections.emptyList() : history;
    }

    @Override
    public ConnectorJarIdentifier uploadConnectorJar(long jobId, ConnectorJar connectorJar) {
        return hazelcastClient
                .getSerializationService()
                .toObject(
                        hazelcastClient.requestOnMasterAndDecodeResponse(
                                SeaTunnelUploadConnectorJarCodec.encodeRequest(
                                        jobId,
                                        hazelcastClient
                                                .getSerializationService()
                                                .toData(connectorJar)),
                                SeaTunnelUploadConnectorJarCodec::decodeResponse));
    }

    @Override
    public String printMessageToMaster(String message) {
        return hazelcastClient.requestOnMasterAndDecodeResponse(
                SeaTunnelPrintMessageCodec.encodeRequest(message),
                SeaTunnelPrintMessageCodec::decodeResponse);
    }

    @Override
    public Map<String, String> getClusterHealthMetrics() {
        Set<Member> members = hazelcastClient.getHazelcastInstance().getCluster().getMembers();
        Map<String, String> healthMetricsMap = new HashMap<>();
        members.forEach(
                member ->
                        healthMetricsMap.put(
                                member.getAddress().toString(), getMetricsByMember(member)));
        return healthMetricsMap;
    }

    @Override
    public String getHealthMetrics(String address) {
        Set<Member> members = hazelcastClient.getHazelcastInstance().getCluster().getMembers();
        Member member =
                members.stream()
                        .filter(m -> m.getAddress().toString().equals(address))
                        .findFirst()
                        .orElseThrow(
                                () ->
                                        new IllegalArgumentException(
                                                "Member with address "
                                                        + address
                                                        + " not found in the cluster."));
        return getMetricsByMember(member);
    }

    private String getMetricsByMember(Member member) {
        String metrics =
                hazelcastClient.requestAndDecodeResponse(
                        member.getUuid(),
                        SeaTunnelGetClusterHealthMetricsCodec.encodeRequest(),
                        SeaTunnelGetClusterHealthMetricsCodec::decodeResponse);
        return JsonUtils.toJsonString(
                SeaTunnelClient.parseHealthMetricsString(
                        metrics, member.getAddress().toString(), getLogger(SeaTunnelClient.class)));
    }

    @Override
    public Logger getLogger(Class<?> clazz) {
        return hazelcastClient.getLogger(clazz);
    }

    @Override
    public void close() {
        hazelcastClient.shutdown();
    }
}
