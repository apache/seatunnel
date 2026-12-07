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
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.job.JobStatusData;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.PendingJobInfo;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.telemetry.log.operation.CleanLogOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.EntryEvent;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.logging.ILogger;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryExpiredListener;
import com.hazelcast.projection.Projections;
import com.hazelcast.query.Predicates;
import com.hazelcast.spi.impl.NodeEngine;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.Getter;

import java.io.Serializable;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class JobHistoryService implements AutoCloseable {

    private final NodeEngine nodeEngine;

    /**
     * IMap key is one of jobId {@link
     * org.apache.seatunnel.engine.server.dag.physical.PipelineLocation} and {@link
     * org.apache.seatunnel.engine.server.execution.TaskGroupLocation}
     *
     * <p>The value of IMap is one of {@link JobStatus} {@link PipelineStatus} {@link
     * org.apache.seatunnel.engine.server.execution.ExecutionState}
     *
     * <p>This IMap is used to recovery runningJobStateIMap in JobMaster when a new master node
     * active
     */
    private final IMap<Object, Object> runningJobStateIMap;

    private final ILogger logger;

    /**
     * key: job id; <br>
     * value: job master;
     */
    private final Map<Long, JobMaster> runningJobMasterMap;

    /**
     * key: job id; <br>
     * value: PendingJobInfo;
     */
    private final Map<Long, PendingJobInfo> pendingJobInfoMap;

    /** finishedJobVertexInfoImap key is jobId and value is JobDAGInfo */
    private final IMap<Long, JobDAGInfo> finishedJobDAGInfoImap;

    /**
     * finishedJobStateImap key is jobId and value is jobState(json) JobStateData Indicates the
     * status of the job, pipeline, and task
     */
    @Getter private final IMap<Long, JobState> finishedJobStateImap;

    private final IMap<Long, JobMetrics> finishedJobMetricsImap;

    private final ObjectMapper objectMapper;

    private final int finishedJobExpireTime;

    private final Map<String, AtomicLong> finishedJobCleanupTotals = new ConcurrentHashMap<>();

    /**
     * Registration id of the expiration listener added on {@link #finishedJobStateImap} in the
     * constructor. The finished-job IMaps are cluster-wide structures, so listener registrations
     * survive this service instance and must be removed explicitly by {@link #close()}.
     */
    private final UUID finishedJobStateListenerId;

    /**
     * Registration id of the expiration listener added on {@link #finishedJobMetricsImap} in the
     * constructor, kept so that {@link #close()} can deregister it.
     */
    private final UUID finishedJobMetricsListenerId;

    /**
     * Registration id of the expiration listener added on {@link #finishedJobDAGInfoImap} in the
     * constructor, kept so that {@link #close()} can deregister it.
     */
    private final UUID finishedJobDAGInfoListenerId;

    public JobHistoryService(
            NodeEngine nodeEngine,
            IMap<Object, Object> runningJobStateIMap,
            ILogger logger,
            Map<Long, PendingJobInfo> pendingJobMasterMap,
            Map<Long, JobMaster> runningJobMasterMap,
            IMap<Long, JobState> finishedJobStateImap,
            IMap<Long, JobMetrics> finishedJobMetricsImap,
            IMap<Long, JobDAGInfo> finishedJobVertexInfoImap,
            int finishedJobExpireTime) {
        this.nodeEngine = nodeEngine;
        this.runningJobStateIMap = runningJobStateIMap;
        this.logger = logger;
        this.pendingJobInfoMap = pendingJobMasterMap;
        this.runningJobMasterMap = runningJobMasterMap;
        this.finishedJobStateImap = finishedJobStateImap;
        this.finishedJobMetricsImap = finishedJobMetricsImap;
        this.finishedJobDAGInfoImap = finishedJobVertexInfoImap;
        this.objectMapper = new ObjectMapper();
        this.objectMapper.configure(SerializationFeature.FAIL_ON_EMPTY_BEANS, false);
        this.finishedJobExpireTime = finishedJobExpireTime;
        UUID stateListenerId = null;
        UUID metricsListenerId = null;
        UUID dagInfoListenerId;
        try {
            stateListenerId =
                    this.finishedJobStateImap.addEntryListener(
                            new FinishedJobExpiredListener<>(Constant.IMAP_FINISHED_JOB_STATE),
                            true);
            metricsListenerId =
                    this.finishedJobMetricsImap.addEntryListener(
                            new FinishedJobExpiredListener<>(Constant.IMAP_FINISHED_JOB_METRICS),
                            true);
            dagInfoListenerId =
                    this.finishedJobDAGInfoImap.addEntryListener(
                            new JobInfoExpiredListener(Constant.IMAP_FINISHED_JOB_VERTEX_INFO),
                            true);
        } catch (RuntimeException e) {
            // A failed constructor is never published to the coordinator, so it must release
            // registrations already acquired before propagating the original failure.
            removeEntryListenerQuietly(
                    this.finishedJobStateImap, stateListenerId, Constant.IMAP_FINISHED_JOB_STATE);
            removeEntryListenerQuietly(
                    this.finishedJobMetricsImap,
                    metricsListenerId,
                    Constant.IMAP_FINISHED_JOB_METRICS);
            throw e;
        }
        this.finishedJobStateListenerId = stateListenerId;
        this.finishedJobMetricsListenerId = metricsListenerId;
        this.finishedJobDAGInfoListenerId = dagInfoListenerId;
    }

    /**
     * Deregisters the finished-job expiration listeners registered by this instance.
     *
     * <p>{@link org.apache.seatunnel.engine.server.CoordinatorService} creates a new
     * JobHistoryService every time this node becomes the active master, while the finished-job
     * IMaps and their listener registrations are cluster-wide and outlive the coordinator
     * lifecycle. This method must be called when the coordinator runtime is cleared, otherwise
     * every master role switch leaks the previous listeners, keeps the old service instance
     * reachable from the IMap listener registry and duplicates expiration side effects such as
     * {@link CleanLogOperation} fan-out and cleanup counters.
     *
     * <p>Only listener registrations are removed here. Read methods of this instance keep working
     * after close, so callers that still hold a reference, for example REST handlers on a node that
     * just left the active master role, are not affected. Calling close more than once is safe
     * because removing an already removed registration is a no-op.
     */
    @Override
    public void close() {
        removeEntryListenerQuietly(
                finishedJobStateImap, finishedJobStateListenerId, Constant.IMAP_FINISHED_JOB_STATE);
        removeEntryListenerQuietly(
                finishedJobMetricsImap,
                finishedJobMetricsListenerId,
                Constant.IMAP_FINISHED_JOB_METRICS);
        removeEntryListenerQuietly(
                finishedJobDAGInfoImap,
                finishedJobDAGInfoListenerId,
                Constant.IMAP_FINISHED_JOB_VERTEX_INFO);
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
            logger.severe("Failed to list all job", e);
            throw new SeaTunnelEngineException(e);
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
                        finishedJobStateImap.values().stream()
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

    /**
     * Reads live jobs and one bounded page of recent terminal records for opt-in telemetry.
     *
     * <p>The predicate filters on owners and paging bounds returned records, not the history scan
     * on owners. Running state wins over pending/history during dispatch and same-ID restore. No
     * task metrics or DAG records are fetched and the aggregate count path stays unchanged.
     */
    public JobStatusMetrics getJobStatusMetrics(
            long earliestFinishTime, long latestFinishTime, int terminalLimit) {
        if (terminalLimit <= 0 || terminalLimit == Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "terminalLimit must be positive and below Integer.MAX_VALUE");
        }
        Map<Long, JobState> states = new LinkedHashMap<>();
        getRunningJobStates().forEach(state -> states.put(state.getJobId(), state));
        getPendingJobStates().forEach(state -> states.putIfAbsent(state.getJobId(), state));
        // Select comparable Long keys, not full JobState values and their nested task state.
        // The extra key detects overflow without retrieving another terminal record's payload.
        Set<Long> terminalIds =
                finishedJobStateImap.keySet(
                        Predicates.pagingPredicate(
                                Predicates.between(
                                        "finishTime", earliestFinishTime, latestFinishTime),
                                terminalLimit + 1));
        List<Long> selectedIds =
                terminalIds.stream().limit(terminalLimit).collect(Collectors.toList());
        Map<Long, JobState> terminal = new HashMap<>();
        if (!selectedIds.isEmpty()) {
            // project() does not support paging predicates. Select a bounded key page first,
            // then project only status fields so pipeline/task maps never cross to this master.
            for (Object[] fields :
                    finishedJobStateImap.project(
                            Projections.multiAttribute(
                                    "jobId",
                                    "jobName",
                                    "jobStatus",
                                    "submitTime",
                                    "startTime",
                                    "finishTime"),
                            Predicates.in("__key", selectedIds.toArray(new Long[0])))) {
                Long id = (Long) fields[0];
                terminal.put(
                        id,
                        new JobState(
                                id,
                                (String) fields[1],
                                (JobStatus) fields[2],
                                (Long) fields[3],
                                (Long) fields[4],
                                (Long) fields[5],
                                null,
                                null));
            }
        }
        // Projections are unordered and records may expire between queries. Preserve key-page
        // order and let live state win; the final loop also rechecks the terminal time bounds.
        for (Long id : selectedIds) {
            JobState state = terminal.get(id);
            if (state != null) {
                states.putIfAbsent(id, state);
            }
        }
        List<JobStatusData> jobs = new ArrayList<>();
        boolean truncated = terminalIds.size() > terminalLimit;
        int terminalCount = 0;
        for (JobState state : states.values()) {
            if (state.getJobStatus() != null && state.getJobStatus().isEndState()) {
                // Terminal JobMasters can remain coordinator-owned during delayed cleanup.
                // Apply the same history bounds before emitting them, regardless of source.
                Long finished = state.getFinishTime();
                if (finished == null
                        || finished < earliestFinishTime
                        || finished > latestFinishTime) {
                    continue;
                }
                if (terminalCount++ >= terminalLimit) {
                    truncated = true;
                    continue;
                }
            }
            jobs.add(
                    new JobStatusData(
                            state.getJobId(),
                            state.getJobName(),
                            state.getJobStatus(),
                            state.getSubmitTime(),
                            state.getStartTime(),
                            state.getFinishTime()));
        }
        return new JobStatusMetrics(jobs, truncated);
    }

    /**
     * A scrape-local result; never persisted or sent as an engine protocol object. The truncation
     * flag describes query completeness independently of live-ID deduplication.
     */
    @Getter
    @AllArgsConstructor
    public static final class JobStatusMetrics {
        /**
         * One record per job ID, with live state taking precedence over retained history. Pipeline
         * and DAG payloads are intentionally excluded from the telemetry result.
         */
        private final List<JobStatusData> jobs;
        /**
         * True if the terminal page or emitted terminal count overflowed. A partial terminal page
         * must never be advertised as a complete set of recent outcomes.
         */
        private final boolean terminalJobsTruncated;
    }

    /** Counts retained states on their owning members without returning full job records. */
    public Map<JobStatus, Long> getJobStatusCounts() {
        List<JobState> runningJobStates = getRunningJobStates();
        List<JobState> pendingJobStates = getPendingJobStates();
        Set<Long> activeJobIds =
                Stream.concat(runningJobStates.stream(), pendingJobStates.stream())
                        .map(JobState::getJobId)
                        .collect(Collectors.toSet());
        Map<JobStatus, Long> counts =
                finishedJobStateImap.aggregate(new JobStatusCountAggregator(activeJobIds));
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
                            JobImmutableInformation information =
                                    entry.getValue().getJobMaster().getJobImmutableInformation();
                            return new JobState(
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
            JobImmutableInformation jobImmutableInformation =
                    pendingJobInfoMap.get(jobId).getJobMaster().getJobImmutableInformation();
            return new JobState(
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
                : finishedJobStateImap.getOrDefault(jobId, null);
    }

    public JobMetrics getJobMetrics(Long jobId) {
        return finishedJobMetricsImap.getOrDefault(jobId, JobMetrics.empty());
    }

    public JobDAGInfo getJobDAGInfo(Long jobId) {
        return finishedJobDAGInfoImap.getOrDefault(jobId, null);
    }

    // Get detailed status of a single job as json
    public String getJobDetailStateAsString(Long jobId) {
        JobState jobStatus = getJobDetailState(jobId);
        if (null != jobStatus) {
            try {
                return objectMapper.writeValueAsString(jobStatus);
            } catch (JsonProcessingException e) {
                logger.severe("serialize jobStateMapper err", e);
                ObjectNode objectNode = objectMapper.createObjectNode();
                objectNode.put("err", "serialize jobStateMapper err");
                return objectNode.toString();
            }
        }
        ObjectNode objectNode = objectMapper.createObjectNode();
        objectNode.put("err", String.format("jobId : %s not found", jobId));
        return objectNode.toString();
    }

    public void storeFinishedJobState(JobMaster jobMaster) {
        JobState jobState = toJobStateMapper(jobMaster, false);
        jobState.setErrorMessage(jobMaster.getErrorMessage());
        finishedJobStateImap.put(jobState.jobId, jobState, finishedJobExpireTime, TimeUnit.MINUTES);
    }

    public void storeFinishedJobState(JobState jobState) {
        finishedJobStateImap.put(jobState.jobId, jobState, finishedJobExpireTime, TimeUnit.MINUTES);
    }

    public void storeFinishedPipelineMetrics(long jobId, JobMetrics metrics) {
        finishedJobMetricsImap.computeIfAbsent(jobId, key -> JobMetrics.of(new HashMap<>()));
        JobMetrics newMetrics = finishedJobMetricsImap.get(jobId).merge(metrics);
        finishedJobMetricsImap.put(jobId, newMetrics, finishedJobExpireTime, TimeUnit.MINUTES);
    }

    private JobState toJobStateMapper(JobMaster jobMaster, boolean simple) {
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
                                                    runningJobStateIMap.get(pipelineLocation);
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
                                                                        runningJobStateIMap.get(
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
                                                                        runningJobStateIMap.get(
                                                                                taskGroupLocation));
                                                    });

                                    PipelineStateData pipelineStateData =
                                            new PipelineStateData(pipelineState, taskStateMap);
                                    pipelineStateMapperMap.put(pipelineLocation, pipelineStateData);
                                });
            } catch (Exception e) {
                logger.warning("get job pipeline state err", e);
            }
        }
        JobStatus jobStatus =
                Optional.ofNullable(runningJobStateIMap.get(jobId))
                        .map(status -> ((JobStatus) status))
                        .orElse(jobMaster.getJobStatus());
        String jobName = jobMaster.getJobImmutableInformation().getJobName();
        long submitTime = jobMaster.getJobImmutableInformation().getCreateTime();
        Long startTime = jobMaster.getStateTimestamp(JobStatus.SCHEDULED);
        Long finishTime = null;
        if (jobStatus != null && jobStatus.isEndState()) {
            finishTime = jobMaster.getStateTimestamp(jobStatus);
        }
        return new JobState(
                jobId,
                jobName,
                jobStatus,
                submitTime,
                startTime,
                finishTime,
                pipelineStateMapperMap,
                null);
    }

    public void storeJobInfo(long jobId, JobDAGInfo jobInfo) {
        finishedJobDAGInfoImap.put(jobId, jobInfo, finishedJobExpireTime, TimeUnit.MINUTES);
    }

    public Map<String, Long> getFinishedJobRecordCounts() {
        Map<String, Long> counts = new HashMap<>();
        counts.put(Constant.IMAP_FINISHED_JOB_STATE, (long) finishedJobStateImap.size());
        counts.put(Constant.IMAP_FINISHED_JOB_METRICS, (long) finishedJobMetricsImap.size());
        counts.put(Constant.IMAP_FINISHED_JOB_VERTEX_INFO, (long) finishedJobDAGInfoImap.size());
        return counts;
    }

    public Map<String, Long> getFinishedJobCleanupTotals() {
        Map<String, Long> counts = new HashMap<>();
        counts.put(
                Constant.IMAP_FINISHED_JOB_STATE,
                getFinishedJobCleanupTotal(Constant.IMAP_FINISHED_JOB_STATE));
        counts.put(
                Constant.IMAP_FINISHED_JOB_METRICS,
                getFinishedJobCleanupTotal(Constant.IMAP_FINISHED_JOB_METRICS));
        counts.put(
                Constant.IMAP_FINISHED_JOB_VERTEX_INFO,
                getFinishedJobCleanupTotal(Constant.IMAP_FINISHED_JOB_VERTEX_INFO));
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
     * Removes one entry listener registration from the given IMap without propagating failures.
     * Listener cleanup is best effort and must not break the master switch or shutdown flow, for
     * example when the Hazelcast instance is already shutting down together with the coordinator.
     */
    private void removeEntryListenerQuietly(
            IMap<?, ?> imap, UUID registrationId, String storeName) {
        if (registrationId == null) {
            return;
        }
        try {
            imap.removeEntryListener(registrationId);
        } catch (HazelcastInstanceNotActiveException e) {
            // The node is already stopping; its event service owns the remaining cleanup.
            logger.fine(
                    "Hazelcast stopped while removing finished job listener " + registrationId, e);
        } catch (Exception e) {
            logger.warning(
                    "Failed to remove finished job expiration listener "
                            + registrationId
                            + " of "
                            + storeName,
                    e);
        }
    }

    @AllArgsConstructor
    @Data
    public static final class JobState implements Serializable {
        private static final long serialVersionUID = -1176348098833918960L;
        private Long jobId;
        private String jobName;
        private JobStatus jobStatus;
        private long submitTime;
        private Long startTime;
        private Long finishTime;
        private Map<PipelineLocation, PipelineStateData> pipelineStateMapperMap;
        private String errorMessage;
    }

    @AllArgsConstructor
    @Data
    public static final class PipelineStateData implements Serializable {
        private static final long serialVersionUID = -7875004875757861958L;
        private PipelineStatus pipelineStatus;
        private Map<TaskGroupLocation, ExecutionState> executionStateMap;
    }

    private class FinishedJobExpiredListener<T> implements EntryExpiredListener<Long, T> {
        private final String storeName;

        private FinishedJobExpiredListener(String storeName) {
            this.storeName = storeName;
        }

        @Override
        public void entryExpired(EntryEvent<Long, T> event) {
            incrementFinishedJobCleanupTotal(storeName);
        }
    }

    private class JobInfoExpiredListener implements EntryExpiredListener<Long, JobDAGInfo> {
        private final String storeName;

        private JobInfoExpiredListener(String storeName) {
            this.storeName = storeName;
        }

        @Override
        public void entryExpired(EntryEvent<Long, JobDAGInfo> event) {
            incrementFinishedJobCleanupTotal(storeName);
            Long jobId = event.getKey();
            JobDAGInfo jobDagInfo = event.getOldValue();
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
                                            "clean job log, jobId: "
                                                    + jobId
                                                    + ", address: "
                                                    + address);
                                    try {
                                        NodeEngineUtil.sendOperationToMemberNode(
                                                        nodeEngine,
                                                        new CleanLogOperation(jobId),
                                                        new Address(
                                                                address.getHostname(),
                                                                address.getPort()))
                                                .join();
                                    } catch (UnknownHostException e) {
                                        throw new RuntimeException(e);
                                    }
                                });
            } catch (Exception e) {
                logger.warning("clean job log err", e);
            }
        }
    }
}
