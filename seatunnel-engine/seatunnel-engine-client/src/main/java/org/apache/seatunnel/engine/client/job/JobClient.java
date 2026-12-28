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

import org.apache.seatunnel.engine.client.EngineClient;
import org.apache.seatunnel.engine.client.util.ContentFormatUtil;
import org.apache.seatunnel.engine.common.job.JobStatusData;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;

import lombok.NonNull;

import java.util.Collections;
import java.util.List;

public class JobClient {
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private final EngineClient engineClient;

    public JobClient(@NonNull EngineClient engineClient) {
        this.engineClient = engineClient;
    }

    public long getNewJobId() {
        return engineClient.getNewJobId();
    }

    public ClientJobProxy createJobProxy(@NonNull JobImmutableInformation jobImmutableInformation) {
        return new ClientJobProxy(engineClient, jobImmutableInformation);
    }

    public ClientJobProxy getJobProxy(@NonNull Long jobId) {
        return new ClientJobProxy(engineClient, jobId);
    }

    public String getJobDetailStatus(Long jobId) {
        return engineClient.getJobDetailStatus(jobId);
    }

    /** list all jobId and job status */
    public String listJobStatus(boolean format) {
        String jobStatusStr = engineClient.getAllJobStatus();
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
        return engineClient.getJobStatus(jobId).toString();
    }

    public String getJobMetrics(Long jobId) {
        return engineClient.getJobMetrics(jobId);
    }

    public String getRunningJobMetrics() {
        return engineClient.getRunningJobMetrics();
    }

    public void savePointJob(Long jobId) {
        engineClient.savePointJob(jobId);
    }

    public void cancelJob(Long jobId) {
        this.cancelJob(jobId, false);
    }

    public void cancelJob(Long jobId, boolean force) {
        engineClient.cancelJob(jobId, force);
    }

    public JobDAGInfo getJobInfo(Long jobId) {
        return engineClient.getJobInfo(jobId);
    }

    public JobMetricsRunner.JobMetricsSummary getJobMetricsSummary(Long jobId) {
        long sourceReadCount = 0L;
        long sinkWriteCount = 0L;
        long sinkCommittedCount = 0L;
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

            return new JobMetricsRunner.JobMetricsSummary(
                    sourceReadCount, sinkWriteCount, sinkCommittedCount);
        } catch (JsonProcessingException | NullPointerException e) {
            return new JobMetricsRunner.JobMetricsSummary(
                    sourceReadCount, sinkWriteCount, sinkCommittedCount);
        }
    }

    public List<JobPipelineCheckpointData> getCheckpointData(Long jobId) {
        return getCheckpointData(jobId, RestoreMode.SAVEPOINT);
    }

    public List<JobPipelineCheckpointData> getCheckpointData(Long jobId, RestoreMode restoreMode) {
        return engineClient.getCheckpointData(jobId, restoreMode);
    }

    public CheckpointOverview getCheckpointOverview(Long jobId) {
        return engineClient.getCheckpointOverview(jobId);
    }

    public List<CheckpointHistoryEntry> getCheckpointHistory(
            Long jobId, Integer pipelineId, int limit, CheckpointStatus status) {
        List<CheckpointHistoryEntry> history =
                engineClient.getCheckpointHistory(jobId, pipelineId, limit, status);
        return history == null ? Collections.emptyList() : history;
    }
}
