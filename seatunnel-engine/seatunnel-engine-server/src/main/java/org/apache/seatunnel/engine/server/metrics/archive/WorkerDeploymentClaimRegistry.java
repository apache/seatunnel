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

package org.apache.seatunnel.engine.server.metrics.archive;

import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import java.util.LinkedHashMap;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Supplier;

/**
 * Worker-local idempotency registry ensuring that the same dispatch identity is launched at most
 * once even when deployment RPC acknowledgements are lost and retried.
 *
 * <p>Claims are checked before preparing connector JARs, class loaders, or worker threads.
 * Lightweight outcomes are retained after task exit until explicitly retired so delayed
 * retransmissions cannot re-launch a finished execution when the active context map is already
 * empty.
 */
public class WorkerDeploymentClaimRegistry {

    /** Claim status returned before preparing task resources. */
    public enum ClaimAction {
        /** First arrival of this dispatch identity; caller owns launching the task group. */
        PROCEED,

        /** Same dispatch identity is currently starting on another thread. */
        IN_PROGRESS,

        /**
         * Same dispatch identity already completed launch or finished execution; return cached
         * outcome.
         */
        ALREADY_HANDLED,

        /** Dispatch was addressed to a different member UUID (for example after worker restart). */
        MEMBER_MISMATCH,

        /** Dispatch identity has already been explicitly closed/retired and must not re-claim. */
        CLOSED
    }

    /** Result of attempting to claim a dispatch identity on this worker. */
    public static final class ClaimDecision {
        private final ClaimAction action;
        private final TaskDeployState cachedResult;

        /**
         * Creates a claim decision.
         *
         * @param action decision outcome
         * @param cachedResult previously recorded deploy state when {@link
         *     ClaimAction#ALREADY_HANDLED}
         */
        public ClaimDecision(ClaimAction action, TaskDeployState cachedResult) {
            this.action = action;
            this.cachedResult = cachedResult;
        }

        public ClaimAction getAction() {
            return action;
        }

        public TaskDeployState getCachedResult() {
            return cachedResult;
        }
    }

    private static final class ClaimKey {
        private final String jobRunId;
        private final TaskGroupLocation location;
        private final int attemptSeq;
        private final long executionId;

        private ClaimKey(
                String jobRunId, TaskGroupLocation location, int attemptSeq, long executionId) {
            this.jobRunId = jobRunId;
            this.location = location;
            this.attemptSeq = attemptSeq;
            this.executionId = executionId;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            ClaimKey that = (ClaimKey) o;
            return attemptSeq == that.attemptSeq
                    && executionId == that.executionId
                    && Objects.equals(jobRunId, that.jobRunId)
                    && Objects.equals(location, that.location);
        }

        @Override
        public int hashCode() {
            return Objects.hash(jobRunId, location, attemptSeq, executionId);
        }
    }

    private enum EntryState {
        STARTING,
        DEPLOYED,
        FAILED,
        EXITED,
        CLOSED
    }

    private static final class ClaimEntry {
        private volatile EntryState state;
        private volatile TaskDeployState deployResult;

        private ClaimEntry(EntryState state) {
            this.state = state;
        }
    }

    /** Reads the current member incarnation at the serialized claim boundary. */
    private final Supplier<String> currentMemberUuid;

    private String localMemberUuid;
    // An overflow obligation is owned by an existing claim. Retiring that exact execution
    // also retires any unsent state, including after master takeover or local member reset.
    private final LinkedHashMap<ClaimKey, TaskExecutionState> deferredStates =
            new LinkedHashMap<>();
    private final ConcurrentMap<ClaimKey, ClaimEntry> claims = new ConcurrentHashMap<>();

    /**
     * Creates a deployment claim registry bound to the local worker's cluster member UUID.
     *
     * @param localMemberUuid current member UUID; restarts produce a new UUID
     */
    public WorkerDeploymentClaimRegistry(String localMemberUuid) {
        this(() -> localMemberUuid);
    }

    /** Binds production claims to the live Hazelcast member identity. */
    public WorkerDeploymentClaimRegistry(Supplier<String> currentMemberUuid) {
        this.currentMemberUuid = currentMemberUuid;
    }

    /**
     * Atomically checks member identity and claims a dispatch identity prior to task preparation.
     *
     * @param jobRunId owning job run ID; when {@code null}, legacy callers without run identity
     *     bypass claim tracking
     * @param location logical task group location
     * @param attemptSeq monotonic deployment attempt sequence
     * @param executionId deployment execution ID
     * @param targetMemberUuid expected worker member UUID, or {@code null} for legacy callers
     * @return claim decision indicating whether the caller may proceed
     */
    public synchronized ClaimDecision tryClaim(
            String jobRunId,
            TaskGroupLocation location,
            int attemptSeq,
            long executionId,
            String targetMemberUuid) {
        String currentUuid = currentMemberUuid.get();
        if (!Objects.equals(localMemberUuid, currentUuid)) {
            claims.clear();
            deferredStates.clear();
            localMemberUuid = currentUuid;
        }
        if (targetMemberUuid != null && !Objects.equals(localMemberUuid, targetMemberUuid)) {
            return new ClaimDecision(ClaimAction.MEMBER_MISMATCH, null);
        }
        if (jobRunId == null || location == null || attemptSeq <= 0) {
            return new ClaimDecision(ClaimAction.PROCEED, null);
        }
        ClaimKey key = new ClaimKey(jobRunId, location, attemptSeq, executionId);
        ClaimEntry created = new ClaimEntry(EntryState.STARTING);
        ClaimEntry existing = claims.putIfAbsent(key, created);
        if (existing == null) {
            return new ClaimDecision(ClaimAction.PROCEED, null);
        }
        EntryState state = existing.state;
        if (state == EntryState.STARTING) {
            return new ClaimDecision(ClaimAction.IN_PROGRESS, null);
        }
        if (state == EntryState.CLOSED) {
            return new ClaimDecision(ClaimAction.CLOSED, existing.deployResult);
        }
        return new ClaimDecision(ClaimAction.ALREADY_HANDLED, existing.deployResult);
    }

    /**
     * Records the deploy outcome for an active claim.
     *
     * @param jobRunId owning job run ID
     * @param location task group location
     * @param attemptSeq attempt sequence
     * @param executionId execution ID
     * @param result deploy outcome to return on subsequent duplicate dispatches
     */
    public void recordDeployResult(
            String jobRunId,
            TaskGroupLocation location,
            int attemptSeq,
            long executionId,
            TaskDeployState result) {
        if (jobRunId == null || location == null || attemptSeq <= 0) {
            return;
        }
        ClaimEntry entry = claims.get(new ClaimKey(jobRunId, location, attemptSeq, executionId));
        if (entry != null) {
            entry.deployResult = result;
            entry.state =
                    result != null && result.isSuccess() ? EntryState.DEPLOYED : EntryState.FAILED;
        }
    }

    /**
     * Marks a claimed dispatch as exited while keeping its lightweight result so delayed retries
     * cannot restart the finished execution.
     *
     * @param jobRunId owning job run ID
     * @param location task group location
     * @param attemptSeq attempt sequence
     * @param executionId execution ID
     */
    public synchronized void markExited(
            String jobRunId, TaskGroupLocation location, int attemptSeq, long executionId) {
        if (jobRunId == null || location == null || attemptSeq <= 0) {
            return;
        }
        ClaimEntry entry = claims.get(new ClaimKey(jobRunId, location, attemptSeq, executionId));
        if (entry != null && entry.state != EntryState.CLOSED) {
            entry.state = EntryState.EXITED;
        }
    }

    /**
     * Marks the launch eligibility closed and removes the lightweight claim entry once stale
     * dispatches can no longer arrive.
     *
     * @param jobRunId owning job run ID
     * @param location task group location
     * @param attemptSeq attempt sequence
     * @param executionId execution ID
     * @param releaseMemory {@code true} to remove the entry after launch eligibility is expired
     */
    public synchronized void closeClaim(
            String jobRunId,
            TaskGroupLocation location,
            int attemptSeq,
            long executionId,
            boolean releaseMemory) {
        if (jobRunId == null || location == null || attemptSeq <= 0) {
            return;
        }
        ClaimKey key = new ClaimKey(jobRunId, location, attemptSeq, executionId);
        deferredStates.remove(key);
        if (releaseMemory) {
            claims.remove(key);
        } else {
            ClaimEntry entry = claims.get(key);
            if (entry != null) {
                entry.state = EntryState.CLOSED;
            }
        }
    }

    /**
     * Bound state-only backlog by the outstanding execution claims, with no per-item retry task.
     */
    synchronized void deferState(TaskExecutionState state) {
        ClaimKey key =
                new ClaimKey(
                        state.getJobRunId(),
                        state.getTaskGroupLocation(),
                        state.getAttemptSeq(),
                        state.getExecutionId());
        ClaimEntry entry = claims.get(key);
        if (entry != null && entry.state != EntryState.CLOSED) {
            deferredStates.putIfAbsent(key, state.withoutTerminalMetricsSummary());
        }
    }

    synchronized TaskExecutionState pollDeferredState() {
        if (deferredStates.isEmpty()) {
            return null;
        }
        return deferredStates.remove(deferredStates.keySet().iterator().next());
    }

    /**
     * Returns the number of tracked claim entries for diagnostics and testing.
     *
     * @return current claim table size
     */
    public int size() {
        return claims.size();
    }
}
