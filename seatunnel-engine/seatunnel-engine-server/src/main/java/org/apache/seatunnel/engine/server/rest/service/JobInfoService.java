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

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;
import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.common.utils.DateTimeUtils;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.config.sql.SqlConfigBuilder;
import org.apache.seatunnel.core.starter.utils.ConfigShadeUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.serializable.JobDataSerializerHook;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.master.JobHistoryService.JobState;
import org.apache.seatunnel.engine.server.operation.GetJobStatusOperation;
import org.apache.seatunnel.engine.server.rest.ConfigFormat;
import org.apache.seatunnel.engine.server.rest.RestConstant;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;
import org.apache.seatunnel.engine.server.utils.RestUtil;

import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.internal.nio.BufferObjectDataInput;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.SerializationConstants;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.extern.slf4j.Slf4j;
import scala.Tuple2;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.seatunnel.engine.server.rest.RestConstant.CONFIG_FORMAT;

@Slf4j
public class JobInfoService extends BaseService {

    private volatile IMap<Long, JobInfo> runningJobInfoMap;
    private volatile IMap<Object, Object> runningJobStateMap;
    private final ConcurrentMap<Long, JobBasicInfo> runningJobBasicInfoCache =
            new ConcurrentHashMap<>();

    // Header flags written by Hazelcast's DataSerializableSerializer, which is not public.
    private static final byte DATA_SERIALIZABLE_IDENTIFIED_FLAG = 1;
    private static final byte DATA_SERIALIZABLE_VERSIONED_FLAG = 1 << 1;
    // Length that ObjectDataOutput#writeString writes for a null string.
    private static final int NULL_STRING_LENGTH = -1;
    // Longest job name the fast path accepts. It only decides which decoder runs and does not
    // cap the output: a longer name is read by the full deserialization, cached and returned.
    private static final int MAX_JOB_NAME_BYTES = 64 * 1024;

    public JobInfoService(NodeEngineImpl nodeEngine) {
        super(nodeEngine);
    }

    public JsonObject getJobInfoJson(Long jobId) {
        IMap<Object, Object> jobInfoMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        JobInfo jobInfo = (JobInfo) jobInfoMap.get(jobId);

        if (jobInfo != null) {
            return convertToJson(jobInfo, jobId);
        }

        JobState finishedJobState =
                (JobState)
                        nodeEngine
                                .getHazelcastInstance()
                                .getMap(Constant.IMAP_FINISHED_JOB_STATE)
                                .get(jobId);

        if (finishedJobState != null) {
            JobMetrics finishedJobMetrics =
                    (JobMetrics)
                            nodeEngine
                                    .getHazelcastInstance()
                                    .getMap(Constant.IMAP_FINISHED_JOB_METRICS)
                                    .get(jobId);
            if (finishedJobMetrics == null) {
                finishedJobMetrics = JobMetrics.empty();
            }

            JobDAGInfo finishedJobDAGInfo =
                    (JobDAGInfo)
                            nodeEngine
                                    .getHazelcastInstance()
                                    .getMap(Constant.IMAP_FINISHED_JOB_VERTEX_INFO)
                                    .get(jobId);

            return getJobInfoJson(
                    finishedJobState, finishedJobMetrics.toJsonString(), finishedJobDAGInfo);
        } else {
            return new JsonObject()
                    .add(RestConstant.JOB_ID, jobId.toString())
                    .add(RestConstant.FOUND, false);
        }
    }

    public JsonArray getJobsByStateJson(String state) {
        IMap<Long, JobDAGInfo> finishedJobDAGInfo =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_FINISHED_JOB_VERTEX_INFO);

        return matchingJobStates(state).stream()
                .map(jobState -> toJobInfoJson(jobState, finishedJobDAGInfo))
                .collect(JsonArray::new, JsonArray::add, JsonArray::add);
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

        IMap<Long, JobDAGInfo> finishedJobDAGInfo =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_FINISHED_JOB_VERTEX_INFO);

        List<JobState> matches = matchingJobStates(state);

        JsonArray data =
                matches.stream()
                        .skip(start)
                        .limit(rows)
                        .map(jobState -> toJobInfoJson(jobState, finishedJobDAGInfo))
                        .collect(JsonArray::new, JsonArray::add, JsonArray::add);

        return new JobPage(data, matches.size());
    }

    /** Finished jobs matching {@code state} (all of them when it is empty), newest first. */
    private List<JobState> matchingJobStates(String state) {
        IMap<Long, JobState> finishedJob =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_FINISHED_JOB_STATE);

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

    private JsonObject toJobInfoJson(JobState jobState, IMap<Long, JobDAGInfo> finishedJobDAGInfo) {
        Long jobId = jobState.getJobId();
        return getJobInfoJson(
                jobState,
                getFinishedJobMetricsJson(jobId),
                getFinishedJobDAGInfo(finishedJobDAGInfo, jobId));
    }

    /** A page of job listings plus the number of matches before the page was taken. */
    public static final class JobPage {
        private final JsonArray data;
        private final int total;

        public JobPage(JsonArray data, int total) {
            this.data = data;
            this.total = total;
        }

        public JsonArray getData() {
            return data;
        }

        public int getTotal() {
            return total;
        }
    }

    private String getFinishedJobMetricsJson(Long jobId) {
        try {
            IMap<Long, JobMetrics> finishedJobMetrics =
                    nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_FINISHED_JOB_METRICS);
            JobMetrics metrics = finishedJobMetrics.getOrDefault(jobId, JobMetrics.empty());
            return metrics == null ? JobMetrics.empty().toJsonString() : metrics.toJsonString();
        } catch (Throwable t) {
            log.warn("Failed to load finished job metrics for job {}: {}", jobId, t.getMessage());
            return JobMetrics.empty().toJsonString();
        }
    }

    private JobDAGInfo getFinishedJobDAGInfo(
            IMap<Long, JobDAGInfo> finishedJobDAGInfo, Long jobId) {
        try {
            return finishedJobDAGInfo.get(jobId);
        } catch (Throwable t) {
            log.warn("Failed to load finished job DAG for job {}: {}", jobId, t.getMessage());
            return null;
        }
    }

    public JsonArray getRunningJobsJson() {
        IMap<Long, JobInfo> values = getRunningJobInfoMap();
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
                .collect(JsonArray::new, JsonArray::add, JsonArray::add);
    }

    /**
     * A lightweight version of {@link #getRunningJobsJson()}, used by UI list page.
     *
     * <p>It avoids rebuilding DAG and fetching full metrics to prevent occasional long latency.
     */
    public JsonArray getRunningJobsSummaryJson() {
        long startNs = System.nanoTime();
        IMap<Long, JobInfo> values = getRunningJobInfoMap();
        IMap<Object, Object> jobStateMap = getRunningJobStateMap();
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(true);

        long decodeTotalNs = 0L;
        JsonArray out = new JsonArray();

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
                            jobId, k -> decodeJobBasicInfo(jobId, jobInfo));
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
                Object state = jobStateMap == null ? null : jobStateMap.get(jobId);
                if (state instanceof JobStatus) {
                    jobStatus = ((JobStatus) state).toString();
                } else if (state != null) {
                    jobStatus = String.valueOf(state);
                }
            } catch (Throwable ignored) {
                // ignore
            }

            out.add(
                    new JsonObject()
                            .add(RestConstant.JOB_ID, String.valueOf(jobId))
                            .add(RestConstant.JOB_NAME, jobName)
                            .add(RestConstant.JOB_STATUS, jobStatus)
                            .add(RestConstant.CREATE_TIME, createTime));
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

    private IMap<Long, JobInfo> getRunningJobInfoMap() {
        IMap<Long, JobInfo> local = runningJobInfoMap;
        if (local == null) {
            local = nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
            runningJobInfoMap = local;
        }
        return local;
    }

    private IMap<Object, Object> getRunningJobStateMap() {
        IMap<Object, Object> local = runningJobStateMap;
        if (local == null) {
            local = nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
            runningJobStateMap = local;
        }
        return local;
    }

    /**
     * Returns the name and create time of a running job: from the leading bytes of its serialized
     * {@link JobImmutableInformation} when they have the expected layout, otherwise from the full
     * deserialization.
     *
     * @param jobId the key of the entry in the running-job map
     * @param jobInfo the value of that entry
     * @return {@code null} when there is nothing to decode or the data cannot be deserialized
     */
    @VisibleForTesting
    JobBasicInfo decodeJobBasicInfo(long jobId, JobInfo jobInfo) {
        if (jobInfo == null || jobInfo.getJobImmutableInformation() == null) {
            return null;
        }
        Data data = jobInfo.getJobImmutableInformation();

        // Fast path: only read jobName/createTime from the beginning of JobImmutableInformation.
        // Avoid deserializing the whole JobImmutableInformation which includes LogicalDag and
        // JobConfig (can be very large).
        try {
            JobBasicInfo basicInfo = decodeJobBasicInfoFromPrefix(jobId, data);
            if (basicInfo != null) {
                return basicInfo;
            }
        } catch (Exception e) {
            // Data that the fast path cannot read is expected here. Errors are not caught, so a
            // fatal VM error is not followed by a full deserialization.
            log.debug(
                    "Fast decode of job basic info failed for job {}, data size {} bytes",
                    jobId,
                    data.totalSize(),
                    e);
        }

        // Fallback to full deserialization for compatibility.
        try {
            JobImmutableInformation obj = nodeEngine.getSerializationService().toObject(data);
            return obj == null ? null : new JobBasicInfo(obj.getJobName(), obj.getCreateTime());
        } catch (Exception e) {
            // The result is not cached, so this is logged on every summary request for the job.
            log.warn(
                    "Failed to decode job basic info for job {}, data size {} bytes, the summary shows the job id as its name: {}",
                    jobId,
                    data.totalSize(),
                    e.toString());
            return null;
        }
    }

    /**
     * Reads the leading fields of a serialized {@link JobImmutableInformation} without
     * deserializing the rest of it.
     *
     * <p>The reads mirror Hazelcast's {@code DataSerializableSerializer}: a one-byte header, the
     * factory id and class id of an {@code IdentifiedDataSerializable}, two version bytes when the
     * header says so, then the fields in the order of {@link JobImmutableInformation#writeData}.
     * Every rejection is logged at debug level with the check that failed.
     *
     * @param expectedJobId the key of the entry in the running-job map; the job id in the data must
     *     equal it, which shows that the reads are aligned with the data
     * @param data the serialized {@link JobImmutableInformation}
     * @return the decoded values, or {@code null} when the data does not have that layout or the
     *     decoded values are not plausible, in which case the caller deserializes the whole object
     * @throws IOException when the data ends before the leading fields do; the caller then
     *     deserializes the whole object
     */
    @VisibleForTesting
    JobBasicInfo decodeJobBasicInfoFromPrefix(long expectedJobId, Data data) throws IOException {
        if (data.getType() != SerializationConstants.CONSTANT_TYPE_DATA_SERIALIZABLE) {
            return rejectPrefix(expectedJobId, data, "serializer type id");
        }
        InternalSerializationService serializationService =
                (InternalSerializationService) nodeEngine.getSerializationService();
        BufferObjectDataInput in = serializationService.createObjectDataInput(data);
        byte header = in.readByte();
        if ((header & DATA_SERIALIZABLE_IDENTIFIED_FLAG) == 0
                || in.readInt() != JobDataSerializerHook.FACTORY_ID
                || in.readInt() != JobDataSerializerHook.JOB_IMMUTABLE_INFORMATION) {
            return rejectPrefix(expectedJobId, data, "header flag, factory id or class id");
        }
        if ((header & DATA_SERIALIZABLE_VERSIONED_FLAG) != 0) {
            in.readByte();
            in.readByte();
        }

        // A job id other than the map key means the reads are not aligned with the data.
        if (in.readLong() != expectedJobId) {
            return rejectPrefix(expectedJobId, data, "job id");
        }

        // Check the string length before reading it, so that a misread length can never turn a
        // large part of the payload into a job name.
        int jobNamePosition = in.position();
        int jobNameBytes = in.readInt();
        if (jobNameBytes < NULL_STRING_LENGTH
                || jobNameBytes > MAX_JOB_NAME_BYTES
                || jobNameBytes > data.totalSize() - in.position()) {
            return rejectPrefix(expectedJobId, data, "job name length");
        }
        in.position(jobNamePosition);
        String jobName = in.readString();
        in.readBoolean(); // isStartWithSavePoint
        long createTime = in.readLong();
        // The create time is an epoch timestamp, so anything else means misaligned reads.
        if (createTime <= 0) {
            return rejectPrefix(expectedJobId, data, "create time");
        }
        return new JobBasicInfo(jobName, createTime);
    }

    /**
     * Logs which check of the fast path failed. Without it the full deserialization covers a fast
     * path that rejects every job, and nothing shows that the fast path is not in use.
     *
     * @return always {@code null}, the result of a rejected prefix
     */
    private JobBasicInfo rejectPrefix(long jobId, Data data, String failedCheck) {
        log.debug(
                "Fast decode of job basic info rejected for job {}: check [{}] failed, data size {} bytes, using the full deserialization",
                jobId,
                failedCheck,
                data.totalSize());
        return null;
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

    @VisibleForTesting
    static final class JobBasicInfo {
        final String jobName;
        final long createTime;

        private JobBasicInfo(String jobName, long createTime) {
            this.jobName = jobName;
            this.createTime = createTime;
        }
    }

    private boolean shouldShowAsRunningJob(SeaTunnelServer seaTunnelServer, long jobId) {
        if (seaTunnelServer != null) {
            return seaTunnelServer.getCoordinatorService().shouldShowAsRunningJob(jobId);
        }
        Integer statusOrdinal =
                (Integer)
                        NodeEngineUtil.sendOperationToMasterNode(
                                        nodeEngine, new GetJobStatusOperation(jobId))
                                .join();
        JobStatus status = JobStatus.values()[statusOrdinal];
        return !status.isEndState();
    }

    public JsonObject stopJob(byte[] requestBody) {
        Map<String, Object> map = JsonUtils.toMap(requestHandle(requestBody));
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(false);
        handleStopJob(map, seaTunnelServer, nodeEngine.getNode());
        return new JsonObject().add(RestConstant.JOB_ID, map.get(RestConstant.JOB_ID).toString());
    }

    public JsonArray stopJobs(byte[] requestBody) {
        JsonArray jsonResponse = new JsonArray();
        List<Map> jobList = JsonUtils.toList(requestHandle(requestBody).toString(), Map.class);

        jobList.forEach(
                job -> {
                    handleStopJob(job, getSeaTunnelServer(false), nodeEngine.getNode());
                    jsonResponse.add(
                            new JsonObject()
                                    .add(RestConstant.JOB_ID, (Long) job.get(RestConstant.JOB_ID)));
                });

        return jsonResponse;
    }

    public JsonObject submitJob(Map<String, String> requestParams, byte[] requestBody) {
        validateSubmitRequestParams(requestParams);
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
                config = RestUtil.buildConfig(requestHandle(requestBody));
                break;
        }

        config = ConfigShadeUtils.decryptConfig(config);

        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(false);

        return submitJobInternal(config, requestParams, seaTunnelServer, nodeEngine.getNode());
    }

    public JsonObject submitJob(Map<String, String> requestParams, Config config) {
        validateSubmitRequestParams(requestParams);
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(false);
        return submitJobInternal(config, requestParams, seaTunnelServer, nodeEngine.getNode());
    }

    // Shared by single and batch submits; this validates request parameters without starting a job.
    private void validateSubmitRequestParams(Map<String, String> requestParams) {
        if (requestParams.containsKey(RestConstant.DRY_RUN)
                && requestParams.get(RestConstant.DRY_RUN) != null) {
            throw new IllegalArgumentException("Dry-run is only supported via CLI");
        }
        if (Boolean.parseBoolean(requestParams.get(RestConstant.IS_START_WITH_SAVE_POINT))
                && StringUtils.isBlank(requestParams.get(RestConstant.JOB_ID))) {
            throw new IllegalArgumentException("Please provide jobId when start with save point.");
        }
        for (String idKey :
                new String[] {RestConstant.JOB_ID, RestConstant.RESTORE_SOURCE_JOB_ID}) {
            String value = requestParams.get(idKey);
            if (StringUtils.isNotBlank(value)) {
                try {
                    Long.parseLong(value);
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException(idKey + " must be a numeric job id.", e);
                }
            }
        }
        validateCheckpointRestoreRequest(requestParams);
    }

    public JsonArray submitJobs(byte[] requestBody) {
        List<Tuple2<Map<String, String>, Config>> configTuples =
                RestUtil.buildConfigList(requestHandle(requestBody));

        // Finish preflight for every entry before starting any job. Submission is not
        // transactional.
        List<Tuple2<Map<String, String>, Config>> validatedJobs =
                configTuples.stream()
                        .map(
                                tuple -> {
                                    String urlParams = mapToUrlParams(tuple._1);
                                    Map<String, String> requestParams = new HashMap<>();
                                    RestUtil.buildRequestParams(requestParams, urlParams);
                                    validateSubmitRequestParams(requestParams);
                                    return new Tuple2<>(
                                            requestParams,
                                            ConfigShadeUtils.decryptConfig(tuple._2));
                                })
                        .collect(Collectors.toList());

        return validatedJobs.stream()
                .map(
                        tuple -> {
                            SeaTunnelServer seaTunnelServer = getSeaTunnelServer(false);
                            return submitJobInternal(
                                    tuple._2, tuple._1, seaTunnelServer, nodeEngine.getNode());
                        })
                .collect(JsonArray::new, JsonArray::add, JsonArray::add);
    }

    /**
     * Validates explicit and legacy restore parameters before parsing the submitted job
     * configuration.
     *
     * <p>The explicit mode takes precedence; the legacy savepoint flag is the fallback when no mode
     * is supplied.
     *
     * <p>A blank source ID is equivalent to an omitted source ID. Rejecting it here prevents the
     * restore path from issuing a lookup for a null source after configuration parsing begins. The
     * source job must also have reached an end state: see {@link
     * #rejectRestoreFromActiveSourceJob(RestoreMode, long, JobStatus)}.
     *
     * @param requestParams REST query parameters.
     */
    private void validateCheckpointRestoreRequest(Map<String, String> requestParams) {
        String restoreModeValue = requestParams.get(RestConstant.RESTORE_MODE);
        RestoreMode restoreMode;
        try {
            restoreMode =
                    restoreModeValue == null || restoreModeValue.trim().isEmpty()
                            ? (Boolean.parseBoolean(
                                            requestParams.get(
                                                    RestConstant.IS_START_WITH_SAVE_POINT))
                                    ? RestoreMode.SAVEPOINT
                                    : RestoreMode.NONE)
                            : RestoreMode.valueOf(restoreModeValue.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "restoreMode must be one of NONE, SAVEPOINT, CHECKPOINT.", e);
        }
        if (!restoreMode.isRestore()) {
            return;
        }
        String restoreSourceJobIdValue = requestParams.get(RestConstant.RESTORE_SOURCE_JOB_ID);
        if (restoreMode == RestoreMode.SAVEPOINT && StringUtils.isBlank(restoreSourceJobIdValue)) {
            restoreSourceJobIdValue = requestParams.get(RestConstant.JOB_ID);
        }
        if (restoreSourceJobIdValue == null || restoreSourceJobIdValue.trim().isEmpty()) {
            throw new IllegalArgumentException(
                    "restoreSourceJobId is required when restoreMode=" + restoreMode);
        }
        long restoreSourceJobId;
        try {
            // No trimming: the submit path parses the raw value as well, so a padded ID must fail
            // here with a clear message rather than later with a bare NumberFormatException.
            restoreSourceJobId = Long.parseLong(restoreSourceJobIdValue);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "restoreSourceJobId must be a numeric job id, got: " + restoreSourceJobIdValue,
                    e);
        }
        JobStatus sourceJobStatus;
        try {
            sourceJobStatus = getRestoreSourceJobStatus(restoreSourceJobId);
        } catch (RuntimeException e) {
            throw new IllegalStateException(
                    "Unable to verify restoreSourceJobId="
                            + restoreSourceJobId
                            + " status; retry when the cluster is healthy.",
                    e);
        }
        rejectRestoreFromActiveSourceJob(restoreMode, restoreSourceJobId, sourceJobStatus);
    }

    /**
     * Rejects a restore whose source job has not reached an end state.
     *
     * <p>The Web UI exposes "Restore Latest State" on the Checkpoints tab of any job, including one
     * that is still RUNNING. Restoring from a live job would start a second job from a checkpoint
     * that the source keeps advancing past, so the operator must stop, savepoint or cancel the
     * source first. A source job unknown to the cluster is reported as {@link JobStatus#UNKNOWABLE}
     * and is deliberately not rejected here: the checkpoint lookup that follows returns the
     * dedicated "No checkpoint found" error for it.
     *
     * @param restoreMode requested restore mode, used only for the error message.
     * @param restoreSourceJobId source job whose state is restored.
     * @param sourceJobStatus current status of the source job, or {@code null} when unknown.
     */
    static void rejectRestoreFromActiveSourceJob(
            RestoreMode restoreMode, long restoreSourceJobId, JobStatus sourceJobStatus) {
        if (sourceJobStatus == null || sourceJobStatus.isEndState()) {
            return;
        }
        throw new IllegalArgumentException(
                String.format(
                        "restoreSourceJobId=%d is still %s; stop or cancel the source job before restoring from its %s state",
                        restoreSourceJobId,
                        sourceJobStatus,
                        restoreMode.name().toLowerCase(Locale.ROOT)));
    }

    /**
     * Resolves the source job status on the master, either locally or through {@link
     * GetJobStatusOperation} when this REST node is not the master.
     */
    private JobStatus getRestoreSourceJobStatus(long restoreSourceJobId) {
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(true);
        if (seaTunnelServer != null) {
            return seaTunnelServer.getCoordinatorService().getJobStatus(restoreSourceJobId);
        }
        Integer statusOrdinal =
                (Integer)
                        NodeEngineUtil.sendOperationToMasterNode(
                                        nodeEngine, new GetJobStatusOperation(restoreSourceJobId))
                                .join();
        return statusOrdinal == null ? null : JobStatus.values()[statusOrdinal];
    }
}
