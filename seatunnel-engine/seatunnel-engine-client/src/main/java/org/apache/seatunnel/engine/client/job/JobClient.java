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

package org.apache.seatunnel.engine.client.job;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.type.TypeReference;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.engine.client.SeaTunnelHazelcastClient;
import org.apache.seatunnel.engine.client.util.ContentFormatUtil;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.job.JobStatusData;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelCancelJobCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetCheckpointHistoryCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetCheckpointOverviewCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetJobCheckpointCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetJobDetailStatusCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetJobInfoCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetJobMetricsCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetJobStatusCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelGetRunningJobMetricsCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelListJobStatusCodec;
import org.apache.seatunnel.engine.core.protocol.codec.SeaTunnelSavePointJobCodec;

import lombok.NonNull;

import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

public class JobClient {
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private final SeaTunnelHazelcastClient hazelcastClient;

    public JobClient(@NonNull SeaTunnelHazelcastClient hazelcastClient) {
        this.hazelcastClient = hazelcastClient;
    }

    public long getNewJobId() {
        return hazelcastClient
                .getHazelcastInstance()
                .getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME)
                .newId();
    }

    public ClientJobProxy createJobProxy(@NonNull JobImmutableInformation jobImmutableInformation) {
        return new ClientJobProxy(hazelcastClient, jobImmutableInformation);
    }

    public ClientJobProxy getJobProxy(@NonNull Long jobId) {
        return new ClientJobProxy(hazelcastClient, jobId);
    }

    public String getJobDetailStatus(Long jobId) {
        return hazelcastClient.requestOnMasterAndDecodeResponse(
                SeaTunnelGetJobDetailStatusCodec.encodeRequest(jobId),
                SeaTunnelGetJobDetailStatusCodec::decodeResponse);
    }

    /** list all jobId and job status */
    public String listJobStatus(boolean format) {
        String jobStatusStr =
                hazelcastClient.requestOnMasterAndDecodeResponse(
                        SeaTunnelListJobStatusCodec.encodeRequest(),
                        SeaTunnelListJobStatusCodec::decodeResponse);
        if (!format) {
            return jobStatusStr;
        } else {
            try {
                List<JobStatusData> statusDataList =
                        OBJECT_MAPPER.readValue(
                                jobStatusStr, new TypeReference<List<JobStatusData>>() {});
                statusDataList.sort(
                        (s1, s2) -> {
                            if (s1.getSubmitTime() == s2.getSubmitTime()) {
                                return 0;
                            }
                            return s1.getSubmitTime() > s2.getSubmitTime() ? -1 : 1;
                        });
                return ContentFormatUtil.format(statusDataList);
            } catch (JsonProcessingException e) {
                throw new RuntimeException(e);
            }
        }
    }

    /**
     * get one job status
     *
     * @param jobId jobId
     */
    public String getJobStatus(Long jobId) {
        int jobStatusOrdinal =
                hazelcastClient.requestOnMasterAndDecodeResponse(
                        SeaTunnelGetJobStatusCodec.encodeRequest(jobId),
                        SeaTunnelGetJobStatusCodec::decodeResponse);
        return JobStatus.values()[jobStatusOrdinal].toString();
    }

    public String getJobMetrics(Long jobId) {
        return hazelcastClient.requestOnMasterAndDecodeResponse(
                SeaTunnelGetJobMetricsCodec.encodeRequest(jobId),
                SeaTunnelGetJobMetricsCodec::decodeResponse);
    }

    public String getRunningJobMetrics() {
        return hazelcastClient.requestOnMasterAndDecodeResponse(
                SeaTunnelGetRunningJobMetricsCodec.encodeRequest(),
                SeaTunnelGetRunningJobMetricsCodec::decodeResponse);
    }

    public void savePointJob(Long jobId) {
        PassiveCompletableFuture<Void> cancelFuture =
                hazelcastClient.requestOnMasterAndGetCompletableFuture(
                        SeaTunnelSavePointJobCodec.encodeRequest(jobId));

        cancelFuture.join();
    }

    public void cancelJob(Long jobId) {
        this.cancelJob(jobId, false);
    }

    public void cancelJob(Long jobId, boolean force) {
        PassiveCompletableFuture<Void> cancelFuture =
                hazelcastClient.requestOnMasterAndGetCompletableFuture(
                        SeaTunnelCancelJobCodec.encodeRequest(jobId, force));

        cancelFuture.join();
    }

    public JobDAGInfo getJobInfo(Long jobId) {
        return hazelcastClient
                .getSerializationService()
                .toObject(
                        hazelcastClient.requestOnMasterAndDecodeResponse(
                                SeaTunnelGetJobInfoCodec.encodeRequest(jobId),
                                SeaTunnelGetJobInfoCodec::decodeResponse));
    }

    /**
     * Sums the job metrics that the client prints when a job finishes. The sink error counts add up
     * the {@code SinkErrorRecordsRouted#<sinkId>} and {@code SinkErrorRecordsDropped#<sinkId>}
     * counters of every sink.
     */
    public JobMetricsRunner.JobMetricsSummary getJobMetricsSummary(Long jobId) {
        long sourceReadCount = 0L;
        long sinkWriteCount = 0L;
        long sinkCommittedCount = 0L;
        long sinkErrorRecordsRouted = 0L;
        long sinkErrorRecordsDropped = 0L;
        String jobMetrics = getJobMetrics(jobId);
        try {
            JsonNode jsonNode = OBJECT_MAPPER.readTree(jobMetrics);
            JsonNode sourceReaders = jsonNode.get("SourceReceivedCount");
            JsonNode sinkWriters = jsonNode.get("SinkWriteCount");
            JsonNode sinkCommitteds = jsonNode.get("SinkCommittedCount");

            if (sourceReaders != null) {
                for (int i = 0; i < sourceReaders.size(); i++) {
                    JsonNode sourceReader = sourceReaders.get(i);
                    if (sourceReader != null) {
                        sourceReadCount += sourceReader.get("value").asLong();
                    }
                }
            }

            if (sinkWriters != null) {
                for (int i = 0; i < sinkWriters.size(); i++) {
                    JsonNode sinkWriter = sinkWriters.get(i);
                    if (sinkWriter != null) {
                        sinkWriteCount += sinkWriter.get("value").asLong();
                    }
                }
            }

            if (sinkCommitteds != null) {
                for (int i = 0; i < sinkCommitteds.size(); i++) {
                    JsonNode sinkCommitted = sinkCommitteds.get(i);
                    if (sinkCommitted != null) {
                        sinkCommittedCount += sinkCommitted.get("value").asLong();
                    }
                }
            }

            Iterator<Map.Entry<String, JsonNode>> metrics = jsonNode.fields();
            while (metrics.hasNext()) {
                Map.Entry<String, JsonNode> metric = metrics.next();
                if (isPerSinkMetric(metric.getKey(), MetricNames.SINK_ERROR_RECORDS_ROUTED)) {
                    sinkErrorRecordsRouted += sumValues(metric.getValue());
                } else if (isPerSinkMetric(
                        metric.getKey(), MetricNames.SINK_ERROR_RECORDS_DROPPED)) {
                    sinkErrorRecordsDropped += sumValues(metric.getValue());
                }
            }

            return new JobMetricsRunner.JobMetricsSummary(
                    sourceReadCount,
                    sinkWriteCount,
                    sinkCommittedCount,
                    sinkErrorRecordsRouted,
                    sinkErrorRecordsDropped);
        } catch (JsonProcessingException | NullPointerException e) {
            return new JobMetricsRunner.JobMetricsSummary(
                    sourceReadCount,
                    sinkWriteCount,
                    sinkCommittedCount,
                    sinkErrorRecordsRouted,
                    sinkErrorRecordsDropped);
        }
    }

    private static boolean isPerSinkMetric(String metricName, String metricPrefix) {
        return metricName.startsWith(metricPrefix + "#");
    }

    private static long sumValues(JsonNode measurements) {
        long sum = 0L;
        for (JsonNode measurement : measurements) {
            JsonNode value = measurement == null ? null : measurement.get("value");
            if (value != null) {
                sum += value.asLong();
            }
        }
        return sum;
    }

    public List<JobPipelineCheckpointData> getCheckpointData(Long jobId) {
        return getCheckpointData(jobId, RestoreMode.SAVEPOINT);
    }

    public List<JobPipelineCheckpointData> getCheckpointData(Long jobId, RestoreMode restoreMode) {
        return hazelcastClient
                .getSerializationService()
                .toObject(
                        hazelcastClient.requestOnMasterAndDecodeResponse(
                                SeaTunnelGetJobCheckpointCodec.encodeRequest(
                                        jobId, restoreMode.getCode()),
                                SeaTunnelGetJobCheckpointCodec::decodeResponse));
    }

    public CheckpointOverview getCheckpointOverview(Long jobId) {
        return hazelcastClient
                .getSerializationService()
                .toObject(
                        hazelcastClient.requestOnMasterAndDecodeResponse(
                                SeaTunnelGetCheckpointOverviewCodec.encodeRequest(jobId),
                                SeaTunnelGetCheckpointOverviewCodec::decodeResponse));
    }

    public List<CheckpointHistoryEntry> getCheckpointHistory(
            Long jobId, Integer pipelineId, int limit, CheckpointStatus status) {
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
        return history == null ? Collections.emptyList() : history;
    }
}
