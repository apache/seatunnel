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

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.engine.cluster.ClusterFailures;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobGraphInfo;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.PendingJobInfo;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.telemetry.log.operation.CleanLogOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;
import org.apache.seatunnel.engine.store.FinishedJobStateStore;
import org.apache.seatunnel.engine.store.FinishedJobStore;
import org.apache.seatunnel.engine.store.JobStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastFinishedJobStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastFinishedJobStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastJobStateStore;

import com.hazelcast.cluster.Address;
import com.hazelcast.logging.ILogger;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import lombok.AllArgsConstructor;
import lombok.Data;

import java.io.Serializable;
import java.net.UnknownHostException;
import java.util.HashMap;
import java.util.Map;

/** 3.1.0 history API and serialized records retained by existing members and persisted maps. */
public class JobHistoryService extends JobHistory {

    @Override
    public JobDAGInfo getJobDAGInfo(Long jobId) {
        return JobDAGInfo.from(super.getJobDAGInfo(jobId));
    }

    /** Retains the 3.1 method descriptor used by embedded history services. */
    public void storeJobInfo(long jobId, JobDAGInfo job) {
        super.storeJobInfo(jobId, job);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static FinishedJobStore<JobGraphInfo> legacyPlanStore(IMap<Long, JobDAGInfo> plans) {
        // All writes through this view are converted into the declared 3.1 map value type.
        IMap<Long, JobGraphInfo> records = (IMap) plans;
        return new HazelcastFinishedJobStore<>(records, JobDAGInfo::from);
    }

    private java.util.function.Supplier<IMap<Long, JobState>> legacyStates;

    /** Adapts the history maps supplied by 3.1.0 callers to the store contract. */
    public JobHistoryService(
            NodeEngine nodeEngine,
            IMap<Object, Object> runningJobState,
            ILogger logger,
            Map<Long, PendingJobInfo> pendingJobs,
            Map<Long, ? extends JobController> runningJobs,
            IMap<Long, JobState> states,
            IMap<Long, JobMetrics> metrics,
            IMap<Long, JobDAGInfo> plans,
            int expireMinutes) {
        this(
                nodeEngine,
                new HazelcastJobStateStore(runningJobState),
                logger,
                pendingJobs,
                runningJobs,
                legacyStore(states),
                new HazelcastFinishedJobStore<>(metrics),
                legacyPlanStore(plans),
                expireMinutes);
        this.legacyStates = () -> states;
    }

    public JobHistoryService(
            NodeEngine nodeEngine,
            JobStateStore runningJobStateStore,
            ILogger logger,
            Map<Long, PendingJobInfo> pendingJobs,
            Map<Long, ? extends JobController> runningJobs,
            FinishedJobStateStore<JobHistory.JobState, JobStatus> states,
            FinishedJobStore<JobMetrics> metrics,
            FinishedJobStore<JobGraphInfo> plans,
            int expireMinutes) {
        this(
                nodeEngine,
                runningJobStateStore,
                logger,
                pendingJobs,
                runningJobs,
                states,
                metrics,
                plans,
                expireMinutes,
                (jobId, worker) -> removeWorkerLogs(nodeEngine, jobId, worker));
    }

    public JobHistoryService(
            NodeEngine nodeEngine,
            JobStateStore runningJobStateStore,
            ILogger logger,
            Map<Long, PendingJobInfo> pendingJobs,
            Map<Long, ? extends JobController> runningJobs,
            FinishedJobStateStore<JobHistory.JobState, JobStatus> states,
            FinishedJobStore<JobMetrics> metrics,
            FinishedJobStore<JobGraphInfo> plans,
            int expireMinutes,
            java.util.function.BiConsumer<Long, ExecutionAddress> logCleanup) {
        super(
                logCleanup,
                (message, failure) -> {
                    if (ClusterFailures.isMemberInactive(failure)) {
                        logger.fine(message, failure);
                    } else {
                        logger.warning(message, failure);
                    }
                },
                runningJobStateStore,
                pendingJobs,
                runningJobs,
                states,
                metrics,
                plans,
                expireMinutes);
        this.legacyStates =
                () ->
                        nodeEngine
                                .getHazelcastInstance()
                                .getMap(EngineStateStoreNames.FINISHED_JOB_STATE);
    }

    /** Removes the job logs on a worker that speaks the released 3.1 member protocol. */
    public static void removeWorkerLogs(NodeEngine node, long jobId, ExecutionAddress worker) {
        try {
            NodeEngineUtil.sendOperationToMemberNode(
                            node,
                            new CleanLogOperation(jobId),
                            new Address(worker.getHostname(), worker.getPort()))
                    .join();
        } catch (UnknownHostException e) {
            throw new IllegalArgumentException("Cannot resolve log cleanup worker " + worker, e);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static FinishedJobStateStore<JobHistory.JobState, JobStatus> legacyStore(
            IMap<Long, JobState> states) {
        // All records created by this adapter use the released concrete JobState class.
        IMap<Long, JobHistory.JobState> records = (IMap) states;
        return new HazelcastFinishedJobStateStore<>(records, JobStatusCountAggregator::new);
    }

    /** Compatibility accessor for callers compiled against the 3.1.0 map-based server API. */
    @Deprecated
    public IMap<Long, JobState> getFinishedJobStateImap() {
        return legacyStates.get();
    }

    @Override
    public JobState getJobDetailState(Long jobId) {
        return (JobState) super.getJobDetailState(jobId);
    }

    /** Retains the 3.1 job-master method descriptor. */
    public void storeFinishedJobState(JobMaster jobMaster) {
        super.storeFinishedJobState(jobMaster);
    }

    public void storeFinishedJobState(JobState jobState) {
        super.storeFinishedJobState(jobState);
    }

    @Override
    public JobState createJobState(
            Long jobId,
            String jobName,
            JobStatus jobStatus,
            long submitTime,
            Long startTime,
            Long finishTime,
            Map<PipelineLocation, JobHistory.PipelineStateData> pipelines,
            String errorMessage) {
        Map<PipelineLocation, PipelineStateData> wirePipelines = null;
        if (pipelines != null) {
            wirePipelines = new HashMap<>(pipelines.size());
            for (Map.Entry<PipelineLocation, JobHistory.PipelineStateData> entry :
                    pipelines.entrySet()) {
                JobHistory.PipelineStateData value = entry.getValue();
                wirePipelines.put(
                        entry.getKey(),
                        value instanceof PipelineStateData
                                ? (PipelineStateData) value
                                : createPipelineState(
                                        value.getPipelineStatus(), value.getExecutionStateMap()));
            }
        }
        return new JobState(
                jobId,
                jobName,
                jobStatus,
                submitTime,
                startTime,
                finishTime,
                wirePipelines,
                errorMessage);
    }

    @Override
    protected PipelineStateData createPipelineState(
            PipelineStatus status, Map<TaskGroupLocation, ExecutionState> tasks) {
        return new PipelineStateData(status, tasks);
    }

    @AllArgsConstructor
    @Data
    public static final class JobState implements Serializable, JobHistory.JobState {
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
    public static final class PipelineStateData
            implements Serializable, JobHistory.PipelineStateData {
        private static final long serialVersionUID = -7875004875757861958L;
        private PipelineStatus pipelineStatus;
        private Map<TaskGroupLocation, ExecutionState> executionStateMap;
    }
}
