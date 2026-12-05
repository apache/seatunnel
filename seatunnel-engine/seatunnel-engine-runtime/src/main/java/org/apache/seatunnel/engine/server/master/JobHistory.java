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

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.engine.common.exception.EngineOperationException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.job.JobStatusData;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.JobGraphInfo;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.PendingJobInfo;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.store.FinishedJobStateStore;
import org.apache.seatunnel.engine.store.FinishedJobStore;
import org.apache.seatunnel.engine.store.JobHistoryStoreNames;
import org.apache.seatunnel.engine.store.JobStateStore;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.Setter;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Combines live jobs with terminal records retained by the configured control-state store. */
public class JobHistory implements AutoCloseable {

    /** Record layout is supplied by the active backend so retained 3.1.0 data stays readable. */
    public interface JobState {
        /** Returns the job ID under which this history entry is stored. */
        Long getJobId();

        /** Returns the submitted display name of the job. */
        String getJobName();

        /** Returns the job status captured by this history entry. */
        JobStatus getJobStatus();

        /** Returns the submission time in milliseconds since the Unix epoch. */
        long getSubmitTime();

        /** Returns the recorded start time in epoch milliseconds, or null when unavailable. */
        Long getStartTime();

        /** Returns the recorded completion time in epoch milliseconds, or null when unavailable. */
        Long getFinishTime();

        /** Returns the recorded execution states grouped by pipeline location. */
        Map<PipelineLocation, ? extends PipelineStateData> getPipelineStateMapperMap();

        /** Returns the failure detail recorded for this job, if available. */
        String getErrorMessage();

        /** Attaches the coordinator's failure detail before the job history is persisted. */
        void setErrorMessage(String errorMessage);
    }

    /** Recorded status of one pipeline and its task groups. */
    public interface PipelineStateData {
        /** Returns the pipeline status captured for this history entry. */
        PipelineStatus getPipelineStatus();

        /** Returns the recorded execution state of each task group in this pipeline. */
        Map<TaskGroupLocation, ExecutionState> getExecutionStateMap();
    }

    /** Engine-owned terminal record persisted by independent store providers. */
    @Getter
    @AllArgsConstructor
    public static final class JobStateSnapshot implements JobState {
        private final Long jobId;
        private final String jobName;
        private final JobStatus jobStatus;
        private final long submitTime;
        private final Long startTime;
        private final Long finishTime;
        private final Map<PipelineLocation, PipelineStateSnapshot> pipelineStateMapperMap;
        @Setter private String errorMessage;
    }

    /** Pipeline and task-group states captured together when the job terminates. */
    @Getter
    @AllArgsConstructor
    public static final class PipelineStateSnapshot implements PipelineStateData {
        private final PipelineStatus pipelineStatus;
        private final Map<TaskGroupLocation, ExecutionState> executionStateMap;
    }

    /** Creates the coordinator term's history service over the stores selected at bootstrap. */
    @FunctionalInterface
    public interface Factory {
        /**
         * Creates a history service that combines live job views with retained terminal state,
         * metrics and plans. The supplied maps are live coordinator-owned views; looking up a job
         * can race with admission or completion. The history service writes terminal entries with
         * the supplied retention interval in minutes.
         */
        JobHistory create(
                JobStateStore runningJobStateStore,
                Map<Long, PendingJobInfo> pendingJobs,
                Map<Long, ? extends JobController> runningJobs,
                FinishedJobStateStore<JobState, JobStatus> states,
                FinishedJobStore<JobMetrics> metrics,
                FinishedJobStore<JobGraphInfo> plans,
                int expireMinutes);
    }

    /**
     * Builds the engine history service and binds expiry-driven worker log cleanup to its
     * transport.
     */
    public static Factory factory(BiConsumer<Long, ExecutionAddress> removeJobLogs) {
        return (running, pending, active, states, metrics, plans, retention) ->
                new JobHistory(
                        removeJobLogs,
                        logger::warn,
                        running,
                        pending,
                        active,
                        states,
                        metrics,
                        plans,
                        retention);
    }

    /** Creates the stored form shared with other members and historical jobs. */
    public JobState createJobState(
            Long jobId,
            String jobName,
            JobStatus jobStatus,
            long submitTime,
            Long startTime,
            Long finishTime,
            Map<PipelineLocation, PipelineStateData> pipelines,
            String errorMessage) {
        Map<PipelineLocation, PipelineStateSnapshot> snapshots = null;
        if (pipelines != null) {
            snapshots = new HashMap<>(pipelines.size());
            for (Map.Entry<PipelineLocation, PipelineStateData> entry : pipelines.entrySet()) {
                PipelineStateData pipeline = entry.getValue();
                snapshots.put(
                        entry.getKey(),
                        snapshot(pipeline.getPipelineStatus(), pipeline.getExecutionStateMap()));
            }
        }
        return new JobStateSnapshot(
                jobId,
                jobName,
                jobStatus,
                submitTime,
                startTime,
                finishTime,
                snapshots,
                errorMessage);
    }

    protected PipelineStateData createPipelineState(
            PipelineStatus status, Map<TaskGroupLocation, ExecutionState> tasks) {
        return snapshot(status, tasks);
    }

    private static PipelineStateSnapshot snapshot(
            PipelineStatus status, Map<TaskGroupLocation, ExecutionState> tasks) {
        return new PipelineStateSnapshot(status, tasks == null ? null : new HashMap<>(tasks));
    }

    private static final Logger logger = LoggerFactory.getLogger(JobHistory.class);
    private final BiConsumer<Long, ExecutionAddress> removeJobLogs;
    private final BiConsumer<String, Exception> reportListenerFailure;

    /**
     * The key is one of jobId {@link
     * org.apache.seatunnel.engine.server.dag.physical.PipelineLocation} and {@link
     * org.apache.seatunnel.engine.server.execution.TaskGroupLocation}.
     *
     * <p>The value is one of {@link JobStatus} {@link PipelineStatus} {@link
     * org.apache.seatunnel.engine.server.execution.ExecutionState}.
     *
     * <p>History queries use it to report the state a job or pipeline had at the moment it
     * finished.
     */
    private final JobStateStore runningJobStateStore;

    /**
     * key: job id; <br>
     * value: job master;
     */
    private final Map<Long, ? extends JobController> runningJobMasterMap;

    /**
     * key: job id; <br>
     * value: PendingJobInfo;
     */
    private final Map<Long, PendingJobInfo> pendingJobInfoMap;

    /** key: job id; value: the DAG information of the finished job. */
    private final FinishedJobStore<JobGraphInfo> finishedJobDAGInfoStore;

    /**
     * key: job id; value: the finished job state, including the status of the job, pipelines and
     * tasks.
     */
    @Getter private final FinishedJobStateStore<JobState, JobStatus> finishedJobStateStore;

    private final FinishedJobStore<JobMetrics> finishedJobMetricsStore;

    private final ObjectMapper objectMapper;

    private final int finishedJobExpireTime;

    private final Map<String, AtomicLong> finishedJobCleanupTotals = new ConcurrentHashMap<>();

    /**
     * Registration id of the expiration listener added on {@link #finishedJobStateStore} in the
     * constructor. The finished-job stores are cluster-wide structures, so listener registrations
     * survive this service instance and must be removed explicitly by {@link #close()}.
     */
    private final UUID finishedJobStateListenerId;

    /**
     * Registration id of the expiration listener added on {@link #finishedJobMetricsStore} in the
     * constructor, kept so that {@link #close()} can deregister it.
     */
    private final UUID finishedJobMetricsListenerId;

    /**
     * Registration id of the expiration listener added on {@link #finishedJobDAGInfoStore} in the
     * constructor, kept so that {@link #close()} can deregister it.
     */
    private final UUID finishedJobDAGInfoListenerId;

    protected JobHistory(
            BiConsumer<Long, ExecutionAddress> removeJobLogs,
            BiConsumer<String, Exception> reportListenerFailure,
            JobStateStore runningJobStateStore,
            Map<Long, PendingJobInfo> pendingJobMasterMap,
            Map<Long, ? extends JobController> runningJobMasterMap,
            FinishedJobStateStore<JobState, JobStatus> finishedJobStateStore,
            FinishedJobStore<JobMetrics> finishedJobMetricsStore,
            FinishedJobStore<JobGraphInfo> finishedJobDAGInfoStore,
            int finishedJobExpireTime) {
        this.removeJobLogs = removeJobLogs;
        this.reportListenerFailure = reportListenerFailure;
        this.runningJobStateStore = runningJobStateStore;
        this.pendingJobInfoMap = pendingJobMasterMap;
        this.runningJobMasterMap = runningJobMasterMap;
        this.finishedJobStateStore = finishedJobStateStore;
        this.finishedJobMetricsStore = finishedJobMetricsStore;
        this.finishedJobDAGInfoStore = finishedJobDAGInfoStore;
        this.objectMapper = new ObjectMapper();
        this.objectMapper.configure(SerializationFeature.FAIL_ON_EMPTY_BEANS, false);
        this.finishedJobExpireTime = finishedJobExpireTime;
        UUID stateListenerId = null;
        UUID metricsListenerId = null;
        UUID dagInfoListenerId;
        try {
            stateListenerId =
                    this.finishedJobStateStore.addExpiryListener(
                            (jobId, jobState) ->
                                    incrementFinishedJobCleanupTotal(
                                            JobHistoryStoreNames.FINISHED_JOB_STATE));
            metricsListenerId =
                    this.finishedJobMetricsStore.addExpiryListener(
                            (jobId, jobMetrics) ->
                                    incrementFinishedJobCleanupTotal(
                                            JobHistoryStoreNames.FINISHED_JOB_METRICS));
            dagInfoListenerId =
                    this.finishedJobDAGInfoStore.addExpiryListener(this::onDagInfoExpired);
        } catch (RuntimeException e) {
            // A failed constructor is never published to the coordinator, so it must release
            // registrations already acquired before propagating the original failure.
            removeExpiryListenerQuietly(
                    this.finishedJobStateStore,
                    stateListenerId,
                    JobHistoryStoreNames.FINISHED_JOB_STATE);
            removeExpiryListenerQuietly(
                    this.finishedJobMetricsStore,
                    metricsListenerId,
                    JobHistoryStoreNames.FINISHED_JOB_METRICS);
            throw e;
        }
        this.finishedJobStateListenerId = stateListenerId;
        this.finishedJobMetricsListenerId = metricsListenerId;
        this.finishedJobDAGInfoListenerId = dagInfoListenerId;
    }

    /**
     * Deregisters the finished-job expiration listeners owned by this coordinator. A successor
     * registers its own listeners with the same stores. Closing the previous instance prevents an
     * expiration from sending duplicate worker log cleanup requests or incrementing counters twice.
     *
     * <p>REST handlers can still read retained jobs after the coordinator steps down. Calling this
     * method again is safe.
     */
    @Override
    public void close() {
        removeExpiryListenerQuietly(
                finishedJobStateStore,
                finishedJobStateListenerId,
                JobHistoryStoreNames.FINISHED_JOB_STATE);
        removeExpiryListenerQuietly(
                finishedJobMetricsStore,
                finishedJobMetricsListenerId,
                JobHistoryStoreNames.FINISHED_JOB_METRICS);
        removeExpiryListenerQuietly(
                finishedJobDAGInfoStore,
                finishedJobDAGInfoListenerId,
                JobHistoryStoreNames.FINISHED_JOB_VERTEX_INFO);
    }

    /**
     * Returns the registration ids of the entry listeners owned by this instance, in the order
     * state map, metrics map, DAG info map. Package-private and only intended for tests that verify
     * the listeners are deregistered on close.
     */
    @VisibleForTesting
    List<UUID> getEntryListenerRegistrationIds() {
        return Arrays.asList(
                finishedJobStateListenerId,
                finishedJobMetricsListenerId,
                finishedJobDAGInfoListenerId);
    }

    // Gets the status of a running and completed job.
    public String listAllJob() {
        List<JobStatusData> status = getJobStatusData();
        try {
            return objectMapper.writeValueAsString(status);
        } catch (JsonProcessingException e) {
            logger.error("Failed to list all job", e);
            throw new EngineOperationException(e);
        }
    }

    public List<JobStatusData> getJobStatusData() {
        List<JobStatusData> status = new ArrayList<>();
        final List<JobState> runningJobStateList = getRunningJobStates();
        Set<Long> runningJonIds =
                runningJobStateList.stream().map(JobState::getJobId).collect(Collectors.toSet());

        List<JobState> pendingJobStateList = getPendingJobStates();
        Set<Long> pendingJobIds =
                pendingJobStateList.stream().map(JobState::getJobId).collect(Collectors.toSet());

        Stream.concat(
                        Stream.concat(runningJobStateList.stream(), pendingJobStateList.stream()),
                        finishedJobStateStore.values().stream()
                                .filter(
                                        jobState ->
                                                !runningJonIds.contains(jobState.getJobId())
                                                        && !pendingJobIds.contains(
                                                                jobState.getJobId())))
                .forEach(
                        jobState -> {
                            JobStatusData jobStatusData =
                                    new JobStatusData(
                                            jobState.getJobId(),
                                            jobState.getJobName(),
                                            jobState.getJobStatus(),
                                            jobState.getSubmitTime(),
                                            jobState.getStartTime(),
                                            jobState.getFinishTime());
                            status.add(jobStatusData);
                        });
        return status;
    }

    /** Counts retained states on their owning members without returning full job records. */
    public Map<JobStatus, Long> getJobStatusCounts() {
        List<JobState> runningJobStates = getRunningJobStates();
        List<JobState> pendingJobStates = getPendingJobStates();
        Set<Long> activeJobIds =
                Stream.concat(runningJobStates.stream(), pendingJobStates.stream())
                        .map(JobState::getJobId)
                        .collect(Collectors.toSet());
        Map<JobStatus, Long> counts = finishedJobStateStore.countByStatus(activeJobIds);
        Stream.concat(runningJobStates.stream(), pendingJobStates.stream())
                .forEach(state -> counts.merge(state.getJobStatus(), 1L, Long::sum));
        return counts;
    }

    private List<JobState> getRunningJobStates() {
        return runningJobMasterMap.values().stream()
                .map(master -> toJobStateMapper(master, true))
                .collect(Collectors.toList());
    }

    private List<JobState> getPendingJobStates() {
        return pendingJobInfoMap.entrySet().stream()
                .map(
                        entry -> {
                            Long jobId = entry.getKey();
                            JobDeployment information =
                                    entry.getValue().getJobMaster().getJobImmutableInformation();
                            return createJobState(
                                    jobId,
                                    information.getJobName(),
                                    JobStatus.PENDING,
                                    information.getCreateTime(),
                                    null,
                                    null,
                                    null,
                                    null);
                        })
                .collect(Collectors.toList());
    }

    // Get detailed status of a single job
    public JobState getJobDetailState(Long jobId) {
        if (pendingJobInfoMap.containsKey(jobId)) {
            // return pending job state
            JobDeployment jobImmutableInformation =
                    pendingJobInfoMap.get(jobId).getJobMaster().getJobImmutableInformation();
            return createJobState(
                    jobId,
                    jobImmutableInformation.getJobName(),
                    JobStatus.PENDING,
                    jobImmutableInformation.getCreateTime(),
                    null,
                    null,
                    null,
                    null);
        }
        return runningJobMasterMap.containsKey(jobId)
                ? toJobStateMapper(runningJobMasterMap.get(jobId), false)
                : finishedJobStateStore.getOrDefault(jobId, null);
    }

    public JobMetrics getJobMetrics(Long jobId) {
        return finishedJobMetricsStore.getOrDefault(jobId, JobMetrics.empty());
    }

    public JobGraphInfo getJobDAGInfo(Long jobId) {
        return finishedJobDAGInfoStore.getOrDefault(jobId, null);
    }

    // Get detailed status of a single job as json
    public String getJobDetailStateAsString(Long jobId) {
        JobState jobStatus = getJobDetailState(jobId);
        if (null != jobStatus) {
            try {
                return objectMapper.writeValueAsString(jobStatus);
            } catch (JsonProcessingException e) {
                logger.error("serialize jobStateMapper err", e);
                ObjectNode objectNode = objectMapper.createObjectNode();
                objectNode.put("err", "serialize jobStateMapper err");
                return objectNode.toString();
            }
        }
        ObjectNode objectNode = objectMapper.createObjectNode();
        objectNode.put("err", String.format("jobId : %s not found", jobId));
        return objectNode.toString();
    }

    public void storeFinishedJobState(JobController jobMaster) {
        JobState jobState = toJobStateMapper(jobMaster, false);
        jobState.setErrorMessage(jobMaster.getErrorMessage());
        finishedJobStateStore.putWithExpiry(jobState.getJobId(), jobState, finishedJobExpireTime);
    }

    public void storeFinishedJobState(JobState jobState) {
        finishedJobStateStore.putWithExpiry(jobState.getJobId(), jobState, finishedJobExpireTime);
    }

    public void storeFinishedPipelineMetrics(long jobId, JobMetrics metrics) {
        JobMetrics newMetrics =
                finishedJobMetricsStore
                        .computeIfAbsent(jobId, key -> JobMetrics.of(new HashMap<>()))
                        .merge(metrics);
        finishedJobMetricsStore.putWithExpiry(jobId, newMetrics, finishedJobExpireTime);
    }

    private JobState toJobStateMapper(JobController jobMaster, boolean simple) {
        Long jobId = jobMaster.getJobImmutableInformation().getJobId();
        Map<PipelineLocation, PipelineStateData> pipelineStateMapperMap = new HashMap<>();
        if (!simple) {
            try {
                jobMaster
                        .getPhysicalPlan()
                        .getPipelineList()
                        .forEach(
                                pipeline -> {
                                    PipelineLocation pipelineLocation =
                                            pipeline.getPipelineLocation();
                                    PipelineStatus pipelineState =
                                            (PipelineStatus)
                                                    runningJobStateStore.get(pipelineLocation);
                                    Map<TaskGroupLocation, ExecutionState> taskStateMap =
                                            new HashMap<>();
                                    pipeline.getCoordinatorVertexList()
                                            .forEach(
                                                    coordinator -> {
                                                        TaskGroupLocation taskGroupLocation =
                                                                coordinator.getTaskGroupLocation();
                                                        taskStateMap.put(
                                                                taskGroupLocation,
                                                                (ExecutionState)
                                                                        runningJobStateStore.get(
                                                                                taskGroupLocation));
                                                    });
                                    pipeline.getPhysicalVertexList()
                                            .forEach(
                                                    task -> {
                                                        TaskGroupLocation taskGroupLocation =
                                                                task.getTaskGroupLocation();
                                                        taskStateMap.put(
                                                                taskGroupLocation,
                                                                (ExecutionState)
                                                                        runningJobStateStore.get(
                                                                                taskGroupLocation));
                                                    });

                                    PipelineStateData pipelineStateData =
                                            createPipelineState(pipelineState, taskStateMap);
                                    pipelineStateMapperMap.put(pipelineLocation, pipelineStateData);
                                });
            } catch (Exception e) {
                logger.warn("get job pipeline state err", e);
            }
        }
        JobStatus jobStatus =
                Optional.ofNullable(runningJobStateStore.get(jobId))
                        .map(status -> ((JobStatus) status))
                        .orElse(jobMaster.getJobStatus());
        String jobName = jobMaster.getJobImmutableInformation().getJobName();
        long submitTime = jobMaster.getJobImmutableInformation().getCreateTime();
        Long startTime = jobMaster.getStateTimestamp(JobStatus.SCHEDULED);
        Long finishTime = null;
        if (jobStatus != null && jobStatus.isEndState()) {
            finishTime = jobMaster.getStateTimestamp(jobStatus);
        }
        return createJobState(
                jobId,
                jobName,
                jobStatus,
                submitTime,
                startTime,
                finishTime,
                pipelineStateMapperMap,
                null);
    }

    public void storeJobInfo(long jobId, JobGraphInfo jobInfo) {
        finishedJobDAGInfoStore.putWithExpiry(jobId, jobInfo, finishedJobExpireTime);
    }

    public Map<String, Long> getFinishedJobRecordCounts() {
        Map<String, Long> counts = new HashMap<>();
        counts.put(JobHistoryStoreNames.FINISHED_JOB_STATE, (long) finishedJobStateStore.size());
        counts.put(
                JobHistoryStoreNames.FINISHED_JOB_METRICS, (long) finishedJobMetricsStore.size());
        counts.put(
                JobHistoryStoreNames.FINISHED_JOB_VERTEX_INFO,
                (long) finishedJobDAGInfoStore.size());
        return counts;
    }

    public Map<String, Long> getFinishedJobCleanupTotals() {
        Map<String, Long> counts = new HashMap<>();
        counts.put(
                JobHistoryStoreNames.FINISHED_JOB_STATE,
                getFinishedJobCleanupTotal(JobHistoryStoreNames.FINISHED_JOB_STATE));
        counts.put(
                JobHistoryStoreNames.FINISHED_JOB_METRICS,
                getFinishedJobCleanupTotal(JobHistoryStoreNames.FINISHED_JOB_METRICS));
        counts.put(
                JobHistoryStoreNames.FINISHED_JOB_VERTEX_INFO,
                getFinishedJobCleanupTotal(JobHistoryStoreNames.FINISHED_JOB_VERTEX_INFO));
        return counts;
    }

    private long getFinishedJobCleanupTotal(String storeName) {
        AtomicLong total = finishedJobCleanupTotals.get(storeName);
        return total == null ? 0L : total.get();
    }

    private void incrementFinishedJobCleanupTotal(String storeName) {
        finishedJobCleanupTotals
                .computeIfAbsent(storeName, key -> new AtomicLong())
                .incrementAndGet();
    }

    /**
     * Removes one expiry listener registration without propagating failures.
     *
     * <p>Listener cleanup is best effort and must not break the master switch or shutdown flow.
     */
    private void removeExpiryListenerQuietly(
            FinishedJobStore<?> store, UUID registrationId, String storeName) {
        if (registrationId == null) {
            return;
        }
        try {
            store.removeExpiryListener(registrationId);
        } catch (Exception e) {
            reportListenerFailure.accept(
                    "Failed to remove finished job expiration listener "
                            + registrationId
                            + " of "
                            + storeName,
                    e);
        }
    }

    /**
     * Releases the job logs on every member that ran the job when its DAG information expires.
     *
     * @param jobId finished job id
     * @param jobDagInfo expired DAG information
     */
    private void onDagInfoExpired(Long jobId, JobGraphInfo jobDagInfo) {
        incrementFinishedJobCleanupTotal(JobHistoryStoreNames.FINISHED_JOB_VERTEX_INFO);
        if (jobDagInfo == null) {
            return;
        }
        try {
            Set<ExecutionAddress> historyExecutionPlan =
                    Optional.ofNullable(jobDagInfo.getHistoryExecutionPlan())
                            .orElseGet(Collections::emptySet);
            Stream.concat(
                            historyExecutionPlan.stream(),
                            Stream.of(jobDagInfo.getMaster()).filter(Objects::nonNull))
                    .forEach(
                            address -> {
                                logger.info(
                                        "clean job log, jobId: " + jobId + ", address: " + address);
                                removeJobLogs.accept(jobId, address);
                            });
        } catch (Exception e) {
            logger.warn("clean job log err", e);
        }
    }
}
