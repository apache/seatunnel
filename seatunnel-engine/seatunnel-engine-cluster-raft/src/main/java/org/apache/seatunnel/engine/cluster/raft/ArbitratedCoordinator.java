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

package org.apache.seatunnel.engine.cluster.raft;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.identity.EngineIdGenerator;
import org.apache.seatunnel.engine.cluster.lease.LeaseWorkerMembership;
import org.apache.seatunnel.engine.cluster.lease.WorkerLeaseConfig;
import org.apache.seatunnel.engine.cluster.lease.WorkerLeaseManager;
import org.apache.seatunnel.engine.cluster.lease.WorkerRegistrationService;
import org.apache.seatunnel.engine.cluster.metadata.JobLifecycleState;
import org.apache.seatunnel.engine.cluster.metadata.MetadataInvariantException;
import org.apache.seatunnel.engine.cluster.metadata.MetadataRecord;
import org.apache.seatunnel.engine.cluster.metadata.MetadataRecords;
import org.apache.seatunnel.engine.cluster.metadata.MetadataSnapshot;
import org.apache.seatunnel.engine.cluster.metadata.MetadataStateMachine;
import org.apache.seatunnel.engine.cluster.repository.BlockIdAllocator;
import org.apache.seatunnel.engine.cluster.repository.JobMetadataRepository;
import org.apache.seatunnel.engine.cluster.repository.JobSubmission;
import org.apache.seatunnel.engine.cluster.repository.JobTerminalState;
import org.apache.seatunnel.engine.cluster.repository.StateMachineJobMetadataRepository;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/**
 * Coordinator facade over the arbitrated control plane.
 *
 * <p>It binds the pieces that must agree with each other:
 *
 * <ul>
 *   <li>Raft leadership and term supply the coordinator identity and generation.
 *   <li>Metadata writes go through one majority commit and become visible in the local mirror
 *       before the call returns.
 *   <li>Worker registration/heartbeat/lease state is mirrored into {@code WorkerRegistered} and
 *       {@code WorkerFenced} records, so a new leader can rebuild membership from the log.
 *   <li>Job ids come from committed blocks, and terminal job state, summary blobs and slot releases
 *       are one atomic batch.
 * </ul>
 *
 * <p>All mutating methods check that this node is still a ready leader. A caller that lost
 * leadership gets {@link ClusterUnavailableException} instead of writing anything, which is the
 * fencing point for commands from an old coordinator. The class does not own the server or client
 * and does not close them.
 */
@Experimental
public final class ArbitratedCoordinator implements WorkerRegistrationService {

    private final RatisMetadataServer server;
    private final MetadataStateMachine view;
    private final RaftMetadataCommitter committer;
    private final JobMetadataRepository jobRepository;
    private final BlockIdAllocator idAllocator;
    private final WorkerLeaseManager leaseManager;
    private final LeaseWorkerMembership membership;
    private final List<WorkerLeaseManager.LeaseExpiry> pendingFences = new ArrayList<>();

    public ArbitratedCoordinator(
            RatisMetadataServer server,
            RatisMetadataClient client,
            WorkerLeaseConfig leaseConfig,
            int idBlockSize) {
        this(server, client, leaseConfig, idBlockSize, System::nanoTime);
    }

    /**
     * @param server local Ratis controller
     * @param client client for the same metadata group
     * @param leaseConfig worker lease policy
     * @param idBlockSize job ids committed per allocation
     * @param clock monotonic clock for leases, injected by tests
     */
    public ArbitratedCoordinator(
            RatisMetadataServer server,
            RatisMetadataClient client,
            WorkerLeaseConfig leaseConfig,
            int idBlockSize,
            LongSupplier clock) {
        this.server = Objects.requireNonNull(server, "server");
        this.view = server.getStateMachine().getMetadata();
        this.committer = new RaftMetadataCommitter(client, server.getStateMachine());
        this.jobRepository = new StateMachineJobMetadataRepository(view, committer);
        this.idAllocator =
                new BlockIdAllocator(
                        view, committer, idBlockSize, BlockIdAllocator.FIRST_ENGINE_ID);
        this.leaseManager = new WorkerLeaseManager(leaseConfig, clock);
        this.leaseManager.restore(view.snapshot().getWorkers().values());
        this.membership = new LeaseWorkerMembership(leaseManager);
    }

    public boolean isCoordinator() {
        return server.isLeaderReady();
    }

    /** @return current coordinator generation (the Raft term) */
    public long epoch() {
        return server.getCurrentTerm();
    }

    public JobMetadataRepository jobRepository() {
        return jobRepository;
    }

    public WorkerLeaseManager leaseManager() {
        return leaseManager;
    }

    public LeaseWorkerMembership membership() {
        return membership;
    }

    /**
     * Returns the cluster-unique id generator backed by the id blocks this coordinator commits.
     *
     * <p>Ids stay unique across coordinator switches because a block is committed before any id in
     * it is handed out.
     *
     * @return generator for pipeline, checkpoint and task identifiers
     */
    public EngineIdGenerator idGenerator() {
        return idAllocator::nextId;
    }

    /**
     * Allocates a job id and commits the submission.
     *
     * @param jobName display name
     * @param submitTime submission timestamp in epoch millis
     * @param initialState initial lifecycle state
     * @param jobInformationDigest digest or path of the immutable job information blob
     * @return the allocated job id, committed before this method returns
     */
    public long submitJob(
            String jobName,
            long submitTime,
            JobLifecycleState initialState,
            String jobInformationDigest) {
        requireCoordinator();
        long jobId = idAllocator.nextId();
        jobRepository.commitJobSubmission(
                new JobSubmission(jobId, jobName, submitTime, initialState, jobInformationDigest));
        return jobId;
    }

    /**
     * Registers or renews a worker and commits the membership change.
     *
     * @param workerId stable worker identity
     * @param processInstanceId process identity
     * @param address control-plane address
     * @return the registration decision
     */
    public WorkerLeaseManager.RegistrationResult registerWorker(
            String workerId, String processInstanceId, String address) {
        requireCoordinator();
        Optional<MetadataSnapshot.WorkerEntry> previous = view.worker(workerId);
        WorkerLeaseManager.RegistrationResult result =
                membership.register(workerId, processInstanceId, address);
        if (!result.isAccepted()) {
            return result;
        }
        List<MetadataRecord> batch = new ArrayList<>();
        if (result.getReplacedProcessInstanceId() != null
                && previous.isPresent()
                && !previous.get().isFenced()) {
            batch.add(
                    new MetadataRecords.WorkerFenced(
                            workerId,
                            previous.get().getWorkerEpoch(),
                            "replaced by process instance "
                                    + result.getReplacedProcessInstanceId()));
        }
        batch.add(
                new MetadataRecords.WorkerRegistered(
                        workerId, processInstanceId, result.getEpoch(), address));
        committer.commit(batch);
        return result;
    }

    /**
     * Renews a worker lease.
     *
     * @return the heartbeat decision
     */
    public WorkerLeaseManager.HeartbeatResult heartbeat(
            String workerId, String processInstanceId, long epoch) {
        requireCoordinator();
        return leaseManager.heartbeat(workerId, processInstanceId, epoch);
    }

    /**
     * Records an explicit transport failure; a threshold crossing fences the worker.
     *
     * @return true when this failure fenced the worker
     */
    public boolean reportRpcFailure(String workerId, String processInstanceId, long epoch) {
        requireCoordinator();
        Optional<WorkerLeaseManager.LeaseExpiry> expiry =
                leaseManager.reportRpcFailure(workerId, processInstanceId, epoch);
        if (!expiry.isPresent()) {
            return false;
        }
        return commitFence(expiry.get());
    }

    /**
     * Commits pending fences and evaluates all leases.
     *
     * <p>A fencing decision that could not be committed is retried on the next call before new
     * leases are evaluated, so a transient majority loss does not leave membership and metadata
     * permanently inconsistent.
     *
     * @return number of workers newly fenced in the metadata
     */
    public int expireLeases() {
        requireCoordinator();
        commitPendingFences();
        int fenced = 0;
        for (WorkerLeaseManager.LeaseExpiry expiry : leaseManager.expireLeases()) {
            if (commitFence(expiry)) {
                fenced++;
            }
        }
        return fenced;
    }

    /**
     * Records a checkpoint that reached a quorum, unblocking sink commits.
     *
     * @param jobId job identity
     * @param pipelineId pipeline identity
     * @param checkpointId checkpoint id
     * @param completionTime completion time in epoch millis
     */
    public void completeCheckpoint(
            long jobId, long pipelineId, long checkpointId, long completionTime) {
        requireCoordinator();
        jobRepository.recordCheckpointCompleted(jobId, pipelineId, checkpointId, completionTime);
    }

    /**
     * Commits a terminal job state and all its slot releases atomically.
     *
     * @param terminalState terminal summary
     */
    public void completeJob(JobTerminalState terminalState) {
        requireCoordinator();
        jobRepository.commitJobTerminalState(terminalState);
    }

    /**
     * Removes finished jobs from the authoritative metadata as one deterministic log record.
     *
     * <p>Replicas must not drop history on their own timers: two controllers would delete different
     * entries and diverge. The leader therefore names the jobs, and every replica removes exactly
     * those entries. A job that is still running, still holds slots or still needs cleanup is
     * rejected by the state machine.
     *
     * @param jobIds finished jobs to remove
     */
    public void purgeFinishedJobs(Collection<Long> jobIds) {
        requireCoordinator();
        if (jobIds == null || jobIds.isEmpty()) {
            return;
        }
        committer.commit(
                Collections.singletonList(
                        new MetadataRecords.PurgeFinishedJobs(new ArrayList<>(jobIds))));
    }

    /**
     * Purges the oldest finished jobs whose finish time is before the cutoff.
     *
     * @param finishBeforeMillis exclusive upper bound on the finish time, in epoch millis
     * @param maxJobs maximum number of jobs to remove in this record
     * @return number of jobs removed, or 0 when none is old enough
     */
    public int purgeFinishedJobsOlderThan(long finishBeforeMillis, int maxJobs) {
        requireCoordinator();
        if (maxJobs <= 0) {
            throw new IllegalArgumentException("maxJobs must be positive, got " + maxJobs);
        }
        List<Long> expired =
                listFinishedJobs().stream()
                        .filter(entry -> entry.getFinishTime() < finishBeforeMillis)
                        .sorted(
                                Comparator.comparingLong(
                                                MetadataSnapshot.FinishedJobEntry::getFinishTime)
                                        .thenComparingLong(
                                                MetadataSnapshot.FinishedJobEntry::getJobId))
                        .limit(maxJobs)
                        .map(MetadataSnapshot.FinishedJobEntry::getJobId)
                        .collect(Collectors.toList());
        if (expired.isEmpty()) {
            return 0;
        }
        purgeFinishedJobs(expired);
        return expired.size();
    }

    private List<MetadataSnapshot.FinishedJobEntry> listFinishedJobs() {
        return new ArrayList<>(view.snapshot().getFinishedJobs().values());
    }

    private boolean commitFence(WorkerLeaseManager.LeaseExpiry expiry) {
        Optional<MetadataSnapshot.WorkerEntry> current = view.worker(expiry.workerId());
        if (current.isPresent()
                && current.get().isFenced()
                && current.get().getWorkerEpoch() >= expiry.getWorkerEpoch()) {
            return true;
        }
        try {
            committer.commit(
                    Collections.singletonList(
                            new MetadataRecords.WorkerFenced(
                                    expiry.workerId(),
                                    expiry.getWorkerEpoch(),
                                    expiry.getReason() + ": " + expiry.getDetail())));
            return true;
        } catch (MetadataInvariantException e) {
            throw e;
        } catch (RuntimeException e) {
            pendingFences.add(expiry);
            return false;
        }
    }

    private void commitPendingFences() {
        if (pendingFences.isEmpty()) {
            return;
        }
        List<WorkerLeaseManager.LeaseExpiry> retry = new ArrayList<>(pendingFences);
        pendingFences.clear();
        for (WorkerLeaseManager.LeaseExpiry expiry : retry) {
            commitFence(expiry);
        }
    }

    private void requireCoordinator() {
        if (!server.isLeaderReady()) {
            throw new ClusterUnavailableException(
                    "This controller is not a ready coordinator; current leader is "
                            + server.getLeaderId()
                            + ", term "
                            + server.getCurrentTerm());
        }
    }
}
