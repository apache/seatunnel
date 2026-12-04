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

import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames;

import org.apache.seatunnel.engine.cluster.ClusterFailures;
import org.apache.seatunnel.engine.store.JobStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastJobStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastFinishedJobStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastFinishedJobStore;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.job.JobStatusData;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.store.FinishedJobStateStore;
import org.apache.seatunnel.engine.store.FinishedJobStore;
import com.hazelcast.map.IMap;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.PendingJobInfo;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.telemetry.log.operation.CleanLogOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.logging.ILogger;

import com.hazelcast.cluster.Address;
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
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class JobHistoryService implements AutoCloseable {

    private final NodeEngine nodeEngine;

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

    /** key: job id; value: the DAG information of the finished job. */
    private final FinishedJobStore<JobDAGInfo> finishedJobDAGInfoStore;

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

    /** Adapts the history maps supplied by 3.1.0 callers to the store contract. */
    public JobHistoryService(
            NodeEngine nodeEngine,
            IMap<Object, Object> runningJobState,
            ILogger logger,
            Map<Long, PendingJobInfo> pendingJobs,
            Map<Long, JobMaster> runningJobs,
            IMap<Long, JobState> states,
            IMap<Long, JobMetrics> metrics,
            IMap<Long, JobDAGInfo> plans,
            int expireMinutes) {
        this(nodeEngine, new HazelcastJobStateStore(runningJobState), logger, pendingJobs, runningJobs,
                new HazelcastFinishedJobStateStore<>(states, JobStatusCountAggregator::new),
                new HazelcastFinishedJobStore<>(metrics),
                new HazelcastFinishedJobStore<>(plans),
                expireMinutes);
    }

    public JobHistoryService(
            NodeEngine nodeEngine,
            JobStateStore runningJobStateStore,
            ILogger logger,
            Map<Long, PendingJobInfo> pendingJobMasterMap,
            Map<Long, JobMaster> runningJobMasterMap,
            FinishedJobStateStore<JobState, JobStatus> finishedJobStateStore,
            FinishedJobStore<JobMetrics> finishedJobMetricsStore,
            FinishedJobStore<JobDAGInfo> finishedJobDAGInfoStore,
            int finishedJobExpireTime) {
        this.nodeEngine = nodeEngine;
        this.runningJobStateStore = runningJobStateStore;
        this.logger = logger;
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
                                            EngineStateStoreNames.FINISHED_JOB_STATE));
            metricsListenerId =
                    this.finishedJobMetricsStore.addExpiryListener(
                            (jobId, jobMetrics) ->
                                    incrementFinishedJobCleanupTotal(
                                            EngineStateStoreNames.FINISHED_JOB_METRICS));
            dagInfoListenerId =
                    this.finishedJobDAGInfoStore.addExpiryListener(this::onDagInfoExpired);
        } catch (RuntimeException e) {
            // A failed constructor is never published to the coordinator, so it must release
            // registrations already acquired before propagating the original failure.
            removeExpiryListenerQuietly(
                    this.finishedJobStateStore, stateListenerId, EngineStateStoreNames.FINISHED_JOB_STATE);
            removeExpiryListenerQuietly(
                    this.finishedJobMetricsStore,
                    metricsListenerId,
                    EngineStateStoreNames.FINISHED_JOB_METRICS);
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
     * Finished-job stores and their listener registrations are cluster-wide and outlive the coordinator
     * lifecycle. This method must be called when the coordinator runtime is cleared, otherwise
     * every master role switch leaks the previous listeners, keeps the old service instance
     * reachable from the store listener registry and duplicates expiration side effects such as
     * {@link CleanLogOperation} fan-out and cleanup counters.
     *
     * <p>Only listener registrations are removed here. Read methods of this instance keep working
     * after close, so callers that still hold a reference, for example REST handlers on a node that
     * just left the active master role, are not affected. Calling close more than once is safe
     * because removing an already removed registration is a no-op.
     */
    @Override
    public void close() {
        removeExpiryListenerQuietly(
                finishedJobStateStore,
                finishedJobStateListenerId,
                EngineStateStoreNames.FINISHED_JOB_STATE);
        removeExpiryListenerQuietly(
                finishedJobMetricsStore,
                finishedJobMetricsListenerId,
                EngineStateStoreNames.FINISHED_JOB_METRICS);
        removeExpiryListenerQuietly(
                finishedJobDAGInfoStore,
                finishedJobDAGInfoListenerId,
                EngineStateStoreNames.FINISHED_JOB_VERTEX_INFO);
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
                : finishedJobStateStore.getOrDefault(jobId, null);
    }

    public JobMetrics getJobMetrics(Long jobId) {
        return finishedJobMetricsStore.getOrDefault(jobId, JobMetrics.empty());
    }

    public JobDAGInfo getJobDAGInfo(Long jobId) {
        return finishedJobDAGInfoStore.getOrDefault(jobId, null);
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
        finishedJobStateStore.putWithExpiry(jobState.jobId, jobState, finishedJobExpireTime);
    }

    public void storeFinishedJobState(JobState jobState) {
        finishedJobStateStore.putWithExpiry(jobState.jobId, jobState, finishedJobExpireTime);
    }

    public void storeFinishedPipelineMetrics(long jobId, JobMetrics metrics) {
        JobMetrics newMetrics =
                finishedJobMetricsStore
                        .computeIfAbsent(jobId, key -> JobMetrics.of(new HashMap<>()))
                        .merge(metrics);
        finishedJobMetricsStore.putWithExpiry(jobId, newMetrics, finishedJobExpireTime);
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
                                            new PipelineStateData(pipelineState, taskStateMap);
                                    pipelineStateMapperMap.put(pipelineLocation, pipelineStateData);
                                });
            } catch (Exception e) {
                logger.warning("get job pipeline state err", e);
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
        finishedJobDAGInfoStore.putWithExpiry(jobId, jobInfo, finishedJobExpireTime);
    }

    public Map<String, Long> getFinishedJobRecordCounts() {
        Map<String, Long> counts = new HashMap<>();
        counts.put(EngineStateStoreNames.FINISHED_JOB_STATE, (long) finishedJobStateStore.size());
        counts.put(EngineStateStoreNames.FINISHED_JOB_METRICS, (long) finishedJobMetricsStore.size());
        counts.put(EngineStateStoreNames.FINISHED_JOB_VERTEX_INFO, (long) finishedJobDAGInfoStore.size());
        return counts;
    }

    public Map<String, Long> getFinishedJobCleanupTotals() {
        Map<String, Long> counts = new HashMap<>();
        counts.put(
                EngineStateStoreNames.FINISHED_JOB_STATE,
                getFinishedJobCleanupTotal(EngineStateStoreNames.FINISHED_JOB_STATE));
        counts.put(
                EngineStateStoreNames.FINISHED_JOB_METRICS,
                getFinishedJobCleanupTotal(EngineStateStoreNames.FINISHED_JOB_METRICS));
        counts.put(
                EngineStateStoreNames.FINISHED_JOB_VERTEX_INFO,
                getFinishedJobCleanupTotal(EngineStateStoreNames.FINISHED_JOB_VERTEX_INFO));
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
            if (ClusterFailures.isMemberInactive(e)) {
                // The stopped member's event service owns the remaining cleanup.
                logger.fine("Member stopped while removing finished job listener " + registrationId, e);
            } else {
                logger.warning("Failed to remove finished job expiration listener " + registrationId
                        + " of " + storeName, e);
            }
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

    /**
     * Releases the job logs on every member that ran the job when its DAG information expires.
     *
     * @param jobId finished job id
     * @param jobDagInfo expired DAG information
     */
    private void onDagInfoExpired(Long jobId, JobDAGInfo jobDagInfo) {
        incrementFinishedJobCleanupTotal(EngineStateStoreNames.FINISHED_JOB_VERTEX_INFO);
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
