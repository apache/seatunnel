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

package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.common.utils.DateTimeUtils;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.config.sql.SqlConfigBuilder;
import org.apache.seatunnel.core.starter.utils.ConfigShadeUtils;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.store.FinishedJobStore;
import org.apache.seatunnel.engine.store.FinishedJobStateStore;
import org.apache.seatunnel.engine.store.JobInfoStateStore;
import org.apache.seatunnel.engine.store.JobStateStore;
import org.apache.seatunnel.engine.server.master.JobHistoryService.JobState;
import org.apache.seatunnel.engine.server.operation.GetJobStatusOperation;
import org.apache.seatunnel.engine.server.rest.ConfigFormat;
import org.apache.seatunnel.engine.server.rest.RestConstant;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;
import org.apache.seatunnel.engine.server.utils.RestUtil;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.extern.slf4j.Slf4j;
import scala.Tuple2;

import java.nio.charset.StandardCharsets;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.seatunnel.engine.server.rest.RestConstant.CONFIG_FORMAT;

@Slf4j
public class JobInfoService extends BaseService {

    private volatile JobInfoStateStore<JobInfo> runningJobInfoStateStore;
    private volatile JobStateStore runningJobStateStore;
    private final ConcurrentMap<Long, JobBasicInfo> runningJobBasicInfoCache =
            new ConcurrentHashMap<>();

    public JobInfoService(NodeEngineImpl nodeEngine) {
        super(nodeEngine);
    }

    public ObjectNode getJobInfoJson(Long jobId) {
        JobInfo jobInfo = stateStores().jobInfoStateStore().get(jobId);

        if (jobInfo != null) {
            return convertToJson(jobInfo, jobId);
        }

        JobState finishedJobState = stateStores().finishedJobStateStore().get(jobId);

        if (finishedJobState != null) {
            JobMetrics finishedJobMetrics =
                    stateStores().finishedJobMetricsStore().getOrDefault(jobId, JobMetrics.empty());
            if (finishedJobMetrics == null) {
                finishedJobMetrics = JobMetrics.empty();
            }

            JobDAGInfo finishedJobDAGInfo = stateStores().finishedJobDAGInfoStore().get(jobId);

            return getJobInfoJson(
                    finishedJobState, finishedJobMetrics.toJsonString(), finishedJobDAGInfo);
        } else {
            ObjectNode notFound = JsonUtils.createObjectNode();
            notFound.put(RestConstant.JOB_ID, jobId.toString());
            notFound.put(RestConstant.FOUND, false);
            return notFound;
        }
    }

    public ArrayNode getJobsByStateJson(String state) {
        FinishedJobStore<JobDAGInfo> finishedJobDAGInfo = stateStores().finishedJobDAGInfoStore();

        return matchingJobStates(state).stream()
                .map(jobState -> toJobInfoJson(jobState, finishedJobDAGInfo))
                .collect(JsonUtils::createArrayNode, ArrayNode::add, ArrayNode::addAll);
    }

    /**
     * Returns one page of finished jobs in the given state, newest first, along with the total
     * number of matches before slicing.
     *
     * <p>The slice is applied before the per-job metrics and DAG lookups, so a paged request pays
     * those two point lookups and the metric aggregation only for the rows it actually returns
     * rather than for every retained job.
     */
    public JobPage getJobsByStateJson(String state, int start, int rows) {
        // checked here rather than left to Stream.skip/limit, so any caller gets a message naming
        // the argument instead of an exception from inside the stream pipeline
        if (state == null) {
            throw new IllegalArgumentException("state must not be null, use \"\" for any state");
        }
        if (start < 0) {
            throw new IllegalArgumentException("start must not be negative, but was: " + start);
        }
        if (rows < 1) {
            throw new IllegalArgumentException("rows must be greater than 0, but was: " + rows);
        }

        FinishedJobStore<JobDAGInfo> finishedJobDAGInfo = stateStores().finishedJobDAGInfoStore();

        List<JobState> matches = matchingJobStates(state);

        ArrayNode data =
                matches.stream()
                        .skip(start)
                        .limit(rows)
                        .map(jobState -> toJobInfoJson(jobState, finishedJobDAGInfo))
                        .collect(JsonUtils::createArrayNode, ArrayNode::add, ArrayNode::addAll);

        return new JobPage(data, matches.size());
    }

    /** Finished jobs matching {@code state} (all of them when it is empty), newest first. */
    private List<JobState> matchingJobStates(String state) {
        FinishedJobStateStore<JobState, JobStatus> finishedJob = stateStores().finishedJobStateStore();

        return finishedJob.values().stream()
                .filter(java.util.Objects::nonNull)
                .filter(
                        jobState -> {
                            if (state.isEmpty()) {
                                return true;
                            }
                            return jobState.getJobStatus().name().equals(state.toUpperCase());
                        })
                .sorted(
                        Comparator.comparing(
                                JobState::getFinishTime,
                                Comparator.nullsLast(Comparator.reverseOrder())))
                .collect(Collectors.toList());
    }

    private ObjectNode toJobInfoJson(
            JobState jobState, FinishedJobStore<JobDAGInfo> finishedJobDAGInfo) {
        Long jobId = jobState.getJobId();
        return getJobInfoJson(
                jobState,
                getFinishedJobMetricsJson(jobId),
                getFinishedJobDAGInfo(finishedJobDAGInfo, jobId));
    }

    /** A page of job listings plus the number of matches before the page was taken. */
    public static final class JobPage {
        private final ArrayNode data;
        private final int total;

        public JobPage(ArrayNode data, int total) {
            this.data = data;
            this.total = total;
        }

        public ArrayNode getData() {
            return data;
        }

        public int getTotal() {
            return total;
        }
    }

    private String getFinishedJobMetricsJson(Long jobId) {
        try {
            JobMetrics metrics =
                    stateStores().finishedJobMetricsStore().getOrDefault(jobId, JobMetrics.empty());
            return metrics == null ? JobMetrics.empty().toJsonString() : metrics.toJsonString();
        } catch (Throwable t) {
            log.warn("Failed to load finished job metrics for job {}: {}", jobId, t.getMessage());
            return JobMetrics.empty().toJsonString();
        }
    }

    private JobDAGInfo getFinishedJobDAGInfo(
            FinishedJobStore<JobDAGInfo> finishedJobDAGInfo, Long jobId) {
        try {
            return finishedJobDAGInfo.get(jobId);
        } catch (Throwable t) {
            log.warn("Failed to load finished job DAG for job {}: {}", jobId, t.getMessage());
            return null;
        }
    }

    public ArrayNode getRunningJobsJson() {
        JobInfoStateStore<JobInfo> values = getRunningJobInfoStore();
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(true);
        return values.entrySet().stream()
                .filter(entry -> shouldShowAsRunningJob(seaTunnelServer, entry.getKey()))
                .sorted(
                        Comparator.comparing(
                                entry -> entry.getValue().getInitializationTimestamp(),
                                Comparator.reverseOrder()))
                .map(
                        jobInfoEntry ->
                                convertToJson(
                                        jobInfoEntry.getValue(), jobInfoEntry.getKey(), false))
                .collect(JsonUtils::createArrayNode, ArrayNode::add, ArrayNode::addAll);
    }

    /**
     * A lightweight version of {@link #getRunningJobsJson()}, used by UI list page.
     *
     * <p>It avoids rebuilding DAG and fetching full metrics to prevent occasional long latency.
     */
    public ArrayNode getRunningJobsSummaryJson() {
        long startNs = System.nanoTime();
        JobInfoStateStore<JobInfo> values = getRunningJobInfoStore();
        JobStateStore jobStateStore = getRunningJobStateStore();
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(true);

        long decodeTotalNs = 0L;
        ArrayNode out = JsonUtils.createArrayNode();

        Set<Long> jobIds = new HashSet<>();
        for (Map.Entry<Long, JobInfo> entry : values.entrySet()) {
            long jobId = entry.getKey();
            JobInfo jobInfo = entry.getValue();
            if (!shouldShowAsRunningJob(seaTunnelServer, jobId)) {
                continue;
            }
            jobIds.add(jobId);

            long decodeStartNs = System.nanoTime();
            JobBasicInfo basicInfo =
                    runningJobBasicInfoCache.computeIfAbsent(
                            jobId, k -> decodeJobBasicInfo(jobInfo));
            decodeTotalNs += (System.nanoTime() - decodeStartNs);

            String jobName = basicInfo == null ? String.valueOf(jobId) : basicInfo.jobName;
            String createTime =
                    basicInfo == null
                            ? null
                            : DateTimeUtils.toString(
                                    basicInfo.createTime,
                                    DateTimeUtils.Formatter.YYYY_MM_DD_HH_MM_SS);

            String jobStatus = JobStatus.UNKNOWABLE.toString();
            try {
                Object state = jobStateStore == null ? null : jobStateStore.get(jobId);
                if (state instanceof JobStatus) {
                    jobStatus = ((JobStatus) state).toString();
                } else if (state != null) {
                    jobStatus = String.valueOf(state);
                }
            } catch (Throwable ignored) {
                // ignore
            }

            ObjectNode summary = JsonUtils.createObjectNode();
            summary.put(RestConstant.JOB_ID, String.valueOf(jobId));
            summary.put(RestConstant.JOB_NAME, jobName);
            summary.put(RestConstant.JOB_STATUS, jobStatus);
            summary.put(RestConstant.CREATE_TIME, createTime);
            out.add(summary);
        }

        if (!runningJobBasicInfoCache.isEmpty() && !jobIds.isEmpty()) {
            runningJobBasicInfoCache.keySet().removeIf(id -> !jobIds.contains(id));
        }

        long totalMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
        if (totalMs > 500) {
            log.warn(
                    "running-jobs summary slow: total={}ms jobs={} decode={}ms",
                    totalMs,
                    values.size(),
                    TimeUnit.NANOSECONDS.toMillis(decodeTotalNs));
            Runtime rt = Runtime.getRuntime();
            long usedBytes = rt.totalMemory() - rt.freeMemory();
            log.warn(
                    "running-jobs summary slow diagnostics: totalMs={} jobs={} decodeMs={} "
                            + "heapUsedMB={} heapTotalMB={} heapMaxMB={}",
                    totalMs,
                    values.size(),
                    TimeUnit.NANOSECONDS.toMillis(decodeTotalNs),
                    usedBytes / 1024 / 1024,
                    rt.totalMemory() / 1024 / 1024,
                    rt.maxMemory() / 1024 / 1024);
        } else {
            log.debug(
                    "running-jobs summary: total={}ms jobs={} decode={}ms",
                    totalMs,
                    values.size(),
                    TimeUnit.NANOSECONDS.toMillis(decodeTotalNs));
        }
        return out;
    }

    private JobInfoStateStore<JobInfo> getRunningJobInfoStore() {
        JobInfoStateStore<JobInfo> local = runningJobInfoStateStore;
        if (local == null) {
            local = stateStores().jobInfoStateStore();
            runningJobInfoStateStore = local;
        }
        return local;
    }

    private JobStateStore getRunningJobStateStore() {
        JobStateStore local = runningJobStateStore;
        if (local == null) {
            local = stateStores().jobStateStore();
            runningJobStateStore = local;
        }
        return local;
    }

    private JobBasicInfo decodeJobBasicInfo(JobInfo jobInfo) {
        if (jobInfo == null || jobInfo.getJobImmutableInformation() == null) {
            return null;
        }

        // Fast path: only read jobName/createTime from the beginning of JobImmutableInformation.
        // Avoid deserializing the whole JobImmutableInformation which includes LogicalDag and
        // JobConfig (can be very large).
        try {
            InternalSerializationService serializationService =
                    (InternalSerializationService) nodeEngine.getSerializationService();
            Data data = jobInfo.getJobImmutableInformation();
            com.hazelcast.internal.nio.BufferObjectDataInput in =
                    serializationService.createObjectDataInput(data);

            // IdentifiedDataSerializable header: factoryId + classId.
            in.readInt();
            in.readInt();
            in.readLong(); // jobId
            String jobName = in.readString();
            in.readBoolean(); // isStartWithSavePoint
            long createTime = in.readLong();
            return new JobBasicInfo(jobName, createTime);
        } catch (Throwable t) {
            // Fallback to full deserialization for compatibility.
            try {
                Data data = jobInfo.getJobImmutableInformation();
                JobImmutableInformation obj = nodeEngine.getSerializationService().toObject(data);
                return obj == null ? null : new JobBasicInfo(obj.getJobName(), obj.getCreateTime());
            } catch (Throwable ignored) {
                return null;
            }
        }
    }

    private JobImmutableInformation decodeJobImmutableInformation(JobInfo jobInfo) {
        if (jobInfo == null || jobInfo.getJobImmutableInformation() == null) {
            return null;
        }
        try {
            Data data = jobInfo.getJobImmutableInformation();
            return nodeEngine.getSerializationService().toObject(data);
        } catch (Exception e) {
            log.debug("Decode JobImmutableInformation failed: {}", e.getMessage());
            return null;
        }
    }

    private static final class JobBasicInfo {
        private final String jobName;
        private final long createTime;

        private JobBasicInfo(String jobName, long createTime) {
            this.jobName = jobName;
            this.createTime = createTime;
        }
    }

    private boolean shouldShowAsRunningJob(SeaTunnelServer seaTunnelServer, long jobId) {
        if (seaTunnelServer != null) {
            return seaTunnelServer.getCoordinatorService().shouldShowAsRunningJob(jobId);
        }
        return !getRemoteJobStatus(jobId).isEndState();
    }

    /** Queries the coordinator on behalf of a status client connected to this member. */
    public JobStatus getJobStatus(long jobId) {
        SeaTunnelServer server = getSeaTunnelServer(true);
        return server == null
                ? getRemoteJobStatus(jobId)
                : server.getCoordinatorService().getJobStatus(jobId);
    }

    private JobStatus getRemoteJobStatus(long jobId) {
        Integer statusOrdinal =
                (Integer)
                        NodeEngineUtil.sendOperationToMasterNode(
                                        nodeEngine, new GetJobStatusOperation(jobId))
                                .join();
        return JobStatus.values()[statusOrdinal];
    }

    /** Shares the existing REST cancellation path with clients using the Zeta protocol. */
    public void cancelJob(long jobId, boolean force) {
        Map<String, Object> options = new HashMap<>();
        options.put(RestConstant.JOB_ID, Long.toString(jobId));
        options.put(RestConstant.FORCE, force);
        handleStopJob(options, getSeaTunnelServer(false), nodeEngine.getNode());
    }

    public ObjectNode stopJob(byte[] requestBody) {
        Map<String, Object> map = JsonUtils.toMap(RestUtil.parseRequestBody(requestBody));
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(false);
        handleStopJob(map, seaTunnelServer, nodeEngine.getNode());
        ObjectNode result = JsonUtils.createObjectNode();
        result.put(RestConstant.JOB_ID, map.get(RestConstant.JOB_ID).toString());
        return result;
    }

    public ArrayNode stopJobs(byte[] requestBody) {
        ArrayNode jsonResponse = JsonUtils.createArrayNode();
        List<Map> jobList = JsonUtils.toList(RestUtil.parseRequestBody(requestBody).toString(), Map.class);

        jobList.forEach(
                job -> {
                    handleStopJob(job, getSeaTunnelServer(false), nodeEngine.getNode());
                    ObjectNode stopped = JsonUtils.createObjectNode();
                    stopped.put(RestConstant.JOB_ID, (Long) job.get(RestConstant.JOB_ID));
                    jsonResponse.add(stopped);
                });

        return jsonResponse;
    }

    public ObjectNode submitJob(Map<String, String> requestParams, byte[] requestBody) {

        if (requestParams.containsKey(RestConstant.DRY_RUN)
                && requestParams.get(RestConstant.DRY_RUN) != null) {
            throw new IllegalArgumentException("Dry-run is only supported via CLI");
        }
        if (Boolean.parseBoolean(requestParams.get(RestConstant.IS_START_WITH_SAVE_POINT))
                && requestParams.get(RestConstant.JOB_ID) == null) {
            throw new IllegalArgumentException("Please provide jobId when start with save point.");
        }
        validateCheckpointRestoreRequest(requestParams);
        Config config;
        ConfigFormat configFormat = ConfigFormat.fromString(requestParams.get(CONFIG_FORMAT));

        switch (configFormat) {
            case HOCON:
                config = ConfigFactory.parseString(new String(requestBody, StandardCharsets.UTF_8));
                break;
            case SQL:
                config = SqlConfigBuilder.of(new String(requestBody, StandardCharsets.UTF_8));
                break;
            case JSON:
            default:
                config = RestUtil.buildConfig(RestUtil.parseRequestBody(requestBody));
                break;
        }

        config = ConfigShadeUtils.decryptConfig(config);

        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(false);

        return submitJobInternal(config, requestParams, seaTunnelServer, nodeEngine.getNode());
    }

    public ObjectNode submitJob(Map<String, String> requestParams, Config config) {
        if (requestParams.containsKey(RestConstant.DRY_RUN)
                && requestParams.get(RestConstant.DRY_RUN) != null) {
            throw new IllegalArgumentException("Dry-run is only supported via CLI");
        }
        if (Boolean.parseBoolean(requestParams.get(RestConstant.IS_START_WITH_SAVE_POINT))
                && requestParams.get(RestConstant.JOB_ID) == null) {
            throw new IllegalArgumentException("Please provide jobId when start with save point.");
        }
        validateCheckpointRestoreRequest(requestParams);
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(false);
        return submitJobInternal(config, requestParams, seaTunnelServer, nodeEngine.getNode());
    }

    public ArrayNode submitJobs(byte[] requestBody) {
        List<Tuple2<Map<String, String>, Config>> configTuples =
                RestUtil.buildConfigList(RestUtil.parseRequestBody(requestBody));

        return configTuples.stream()
                .map(
                        tuple -> {
                            String urlParams = mapToUrlParams(tuple._1);
                            Map<String, String> requestParams = new HashMap<>();
                            RestUtil.buildRequestParams(requestParams, urlParams);
                            if (requestParams.containsKey(RestConstant.DRY_RUN)
                                    && requestParams.get(RestConstant.DRY_RUN) != null) {
                                throw new IllegalArgumentException(
                                        "Dry-run is only supported via CLI");
                            }
                            validateCheckpointRestoreRequest(requestParams);
                            SeaTunnelServer seaTunnelServer = getSeaTunnelServer(false);
                            Config decryptConfig = ConfigShadeUtils.decryptConfig(tuple._2);
                            return submitJobInternal(
                                    decryptConfig,
                                    requestParams,
                                    seaTunnelServer,
                                    nodeEngine.getNode());
                        })
                .collect(JsonUtils::createArrayNode, ArrayNode::add, ArrayNode::addAll);
    }

    private void validateCheckpointRestoreRequest(Map<String, String> requestParams) {
        String restoreModeValue = requestParams.get(RestConstant.RESTORE_MODE);
        RestoreMode restoreMode =
                restoreModeValue == null ? RestoreMode.NONE : RestoreMode.valueOf(restoreModeValue);
        if (restoreMode.isRestore()
                && requestParams.get(RestConstant.RESTORE_SOURCE_JOB_ID) == null) {
            throw new IllegalArgumentException(
                    "restoreSourceJobId is required when restoreMode=" + restoreMode);
        }
    }
}
