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
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.PendingJobInfo;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.metrics.archive.MetricsArchiveCoordinator;
import org.apache.seatunnel.engine.server.metrics.archive.MetricsQuality;
import org.apache.seatunnel.engine.server.metrics.archive.RunArchiveRecord;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;
import org.apache.seatunnel.engine.server.telemetry.log.operation.CleanLogOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.EntryEvent;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.logging.ILogger;
import com.hazelcast.map.EntryProcessor;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryExpiredListener;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.NodeEngine;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.Getter;

import java.io.IOException;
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
                // Only expose an archive ticket for a matching terminal decision. Status
                // remains readable for legacy jobs and while the archive is unavailable.
                if (jobStatus.getJobStatus() != null && jobStatus.getJobStatus().isEndState()) {
                    try {
                        RunArchiveRecord run = latestRun(jobId);
                        if (run != null
                                && jobStatus
                                        .getJobStatus()
                                        .name()
                                        .equals(run.getTerminalJobStatus())) {
                            ObjectNode detail = objectMapper.valueToTree(jobStatus);
                            detail.put("jobRunId", run.getJobRunId());
                            detail.put("metricsReady", run.isLegacyProjectionDone());
                            return objectMapper.writeValueAsString(detail);
                        }
                    } catch (RuntimeException unavailable) {
                        logger.warning("Unable to read archive status for " + jobId, unavailable);
                    }
                }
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

    private static final String JOB_METRICS_OWNER_KEY_PREFIX = "job-history-owner:";

    public void storeFinishedPipelineMetrics(long jobId, JobMetrics metrics) {
        if (metrics == null) {
            return;
        }
        finishedJobMetricsImap.executeOnKey(
                jobId, new MetricsHistoryEntryProcessor(metrics, false));
        finishedJobMetricsImap.setTtl(jobId, finishedJobExpireTime, TimeUnit.MINUTES);
    }

    /**
     * Records the authoritative latest run ownership for {@code jobId} so delayed writes from an
     * older run (for example before savepoint re-submission) cannot overwrite the newer run's
     * metrics projection.
     *
     * @param jobId SeaTunnel job identifier
     * @param jobRunId active run identifier
     * @param runEpochMs submission timestamp retained as metadata
     */
    public void registerActiveRunOwner(long jobId, String jobRunId, long runEpochMs) {
        if (jobRunId == null || nodeEngine == null || nodeEngine.getHazelcastInstance() == null) {
            return;
        }
        IMap<Object, Object> ownerMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_METRICS_GROUP_STATE);
        if (ownerMap == null) {
            return;
        }
        String ownerKey = JOB_METRICS_OWNER_KEY_PREFIX + jobId;
        finishedJobMetricsImap.lock(jobId);
        try {
            IMap<Long, JobInfo> runningJobs =
                    nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
            JobInfo current = runningJobs.get(jobId);
            // Only the persisted source of active jobs can replace an existing owner.
            if (current != null && jobRunId.equals(current.getJobRunId())) {
                Object previous = ownerMap.get(ownerKey);
                if (!(previous instanceof String)
                        || !jobRunId.equals(parseOwnerRunId((String) previous))) {
                    // A jobId can be reused. The existing row still belongs to its previous run.
                    ownerMap.put(ownerKey, runEpochMs + ":" + jobRunId);
                }
            }
        } finally {
            finishedJobMetricsImap.unlock(jobId);
        }
    }

    /**
     * Atomically projects a job-wide committed {@link JobMetrics} snapshot (or per-pipeline merge
     * when {@code replaceAll == false}) into {@code finishedJobMetricsImap}, rejecting stale runs
     * that have been superseded by a newer run sharing the same {@code jobId}.
     *
     * @param jobId SeaTunnel job identifier
     * @param jobRunId owning run identifier
     * @param runEpochMs submission epoch of {@code jobRunId}
     * @param metrics metrics snapshot to store
     * @param replaceAll {@code true} when projecting a complete job-committed snapshot
     * @return {@code true} if written, {@code false} if rejected as stale run
     */
    public boolean storeRunMetricsIfLatest(
            long jobId, String jobRunId, long runEpochMs, JobMetrics metrics, boolean replaceAll) {
        return projectRunMetrics(jobId, jobRunId, metrics, replaceAll) == ProjectionOutcome.WRITTEN;
    }

    /** Only a confirmed newer owner may settle a projection without performing the write. */
    public enum ProjectionOutcome {
        WRITTEN,
        SUPERSEDED,
        RETRY
    }

    /** Distinguishes temporary ownership uncertainty from a committed ownership change. */
    public ProjectionOutcome projectRunMetrics(
            long jobId, String jobRunId, JobMetrics metrics, boolean replaceAll) {
        return projectRunMetrics(jobId, jobRunId, metrics, replaceAll, Collections.emptyMap());
    }

    /** Finalize under the same owner lock used by per-pipeline observations and takeover. */
    public ProjectionOutcome projectRunMetrics(
            long jobId,
            String jobRunId,
            JobMetrics metrics,
            boolean committed,
            Map<String, MetricsQuality> qualities) {
        if (metrics == null) {
            return ProjectionOutcome.RETRY;
        }
        if (jobRunId == null || nodeEngine == null || nodeEngine.getHazelcastInstance() == null) {
            storeFinishedPipelineMetrics(jobId, metrics);
            return ProjectionOutcome.WRITTEN;
        }
        IMap<Object, Object> ownerMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_METRICS_GROUP_STATE);
        String ownerKey = JOB_METRICS_OWNER_KEY_PREFIX + jobId;
        finishedJobMetricsImap.lock(jobId);
        try {
            Object owner = ownerMap.get(ownerKey);
            String ownerRun = owner instanceof String ? parseOwnerRunId((String) owner) : null;
            if (ownerRun == null) {
                return ProjectionOutcome.RETRY;
            }
            if (!jobRunId.equals(ownerRun)) {
                return ProjectionOutcome.SUPERSEDED;
            }
            IMap<Long, JobInfo> runningJobs =
                    nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
            JobInfo current = runningJobs.get(jobId);
            if (current != null && !jobRunId.equals(current.getJobRunId())) {
                return ProjectionOutcome.RETRY;
            }
            // An intermediate pipeline write can race a background commit or arrive after it.
            if (owner.equals("committed:" + jobRunId)) {
                return ProjectionOutcome.WRITTEN;
            }
            if (!owner.equals("observed:" + jobRunId)) {
                // Claim an empty row before the first write. After a crash between the write
                // and TTL update the next master can safely reuse that run's observation.
                finishedJobMetricsImap.delete(jobId);
                ownerMap.put(ownerKey, "observed:" + jobRunId);
            }
            JobMetrics merged =
                    MetricsArchiveCoordinator.projectHistory(
                            finishedJobMetricsImap.get(jobId), metrics, qualities);
            finishedJobMetricsImap.set(jobId, merged, finishedJobExpireTime, TimeUnit.MINUTES);
            if (committed) {
                ownerMap.put(ownerKey, "committed:" + jobRunId);
            }
            return ProjectionOutcome.WRITTEN;
        } finally {
            finishedJobMetricsImap.unlock(jobId);
        }
    }

    /** Retires only the expired run's write authorization after its archive work has settled. */
    public void releaseRunOwner(long jobId, String jobRunId) {
        IMap<Object, Object> ownerMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_METRICS_GROUP_STATE);
        String key = JOB_METRICS_OWNER_KEY_PREFIX + jobId;
        Object owner = ownerMap.get(key);
        if (owner instanceof String && jobRunId.equals(parseOwnerRunId((String) owner))) {
            ownerMap.remove(key, owner);
        }
    }

    /**
     * The latest run's dispatch decision survives state cleanup and precedes metrics publication.
     * An empty projection from a queued cancellation must not consume the job ID. Older jobs have
     * no run manifest and retain their original history-based check.
     */
    public boolean hasPriorSubmission(long jobId) {
        JobState finished = finishedJobStateImap.get(jobId);
        if (finished != null && finished.getJobStatus() == JobStatus.FINISHED) {
            return true;
        }
        RunArchiveRecord run = latestRun(jobId);
        return run == null
                ? finishedJobMetricsImap.containsKey(jobId)
                : run.getAuthorizedPipelines().containsValue(Boolean.TRUE);
    }

    /** Resolve the run through the existing projection owner, including before publication. */
    private RunArchiveRecord latestRun(long jobId) {
        IMap<Object, Object> owners =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_METRICS_GROUP_STATE);
        Object owner = owners.get(JOB_METRICS_OWNER_KEY_PREFIX + jobId);
        String runId = owner instanceof String ? parseOwnerRunId((String) owner) : null;
        if (runId == null) {
            return null;
        }
        IMap<String, RunArchiveRecord> runs =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_METRICS_RUN_ARCHIVE);
        RunArchiveRecord run = runs.get(runId);
        return run != null && run.getJobId() == jobId ? run : null;
    }

    /** Confirms ownership before retrying terminal cleanup after JobInfo has been removed. */
    public boolean isLatestMetricsRun(long jobId, String jobRunId) {
        IMap<Object, Object> owners =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_METRICS_GROUP_STATE);
        Object owner = owners.get(JOB_METRICS_OWNER_KEY_PREFIX + jobId);
        return owner instanceof String && jobRunId.equals(parseOwnerRunId((String) owner));
    }

    private static String parseOwnerRunId(String encoded) {
        int idx = encoded.indexOf(':');
        return idx > 0 && idx + 1 < encoded.length() ? encoded.substring(idx + 1) : null;
    }

    /** Partition-atomic updater for {@code finishedJobMetricsImap} preventing lost merges. */
    public static final class MetricsHistoryEntryProcessor
            implements EntryProcessor<Long, JobMetrics, Boolean>, IdentifiedDataSerializable {

        private JobMetrics incoming;
        private boolean replaceAll;

        public MetricsHistoryEntryProcessor() {}

        public MetricsHistoryEntryProcessor(JobMetrics incoming, boolean replaceAll) {
            this.incoming = incoming;
            this.replaceAll = replaceAll;
        }

        @Override
        public Boolean process(Map.Entry<Long, JobMetrics> entry) {
            if (incoming == null) {
                return Boolean.FALSE;
            }
            if (replaceAll || entry.getValue() == null) {
                entry.setValue(incoming);
            } else {
                entry.setValue(entry.getValue().merge(incoming));
            }
            return Boolean.TRUE;
        }

        @Override
        public int getFactoryId() {
            return TaskDataSerializerHook.FACTORY_ID;
        }

        @Override
        public int getClassId() {
            return TaskDataSerializerHook.JOB_HISTORY_METRICS_UPDATE_PROCESSOR;
        }

        @Override
        public void writeData(ObjectDataOutput out) throws IOException {
            out.writeObject(incoming);
            out.writeBoolean(replaceAll);
        }

        @Override
        public void readData(ObjectDataInput in) throws IOException {
            this.incoming = in.readObject();
            this.replaceAll = in.readBoolean();
        }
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
