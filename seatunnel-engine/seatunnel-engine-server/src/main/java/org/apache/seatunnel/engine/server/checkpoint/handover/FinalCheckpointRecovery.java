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

package org.apache.seatunnel.engine.server.checkpoint.handover;

import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.checkpoint.ActionState;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorStatus;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointPlan;
import org.apache.seatunnel.engine.server.checkpoint.PendingCheckpoint;
import org.apache.seatunnel.engine.server.checkpoint.TaskStatistics;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.FinalCheckpointStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;

import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * Decides whether a new master can resume, must restart, or must stop a pipeline. Only a pipeline
 * allocated to a process worker creates a record. A takeover must discover an existing record even
 * if the replacement workers no longer support process execution.
 */
@Slf4j
@RequiredArgsConstructor
public final class FinalCheckpointRecovery {
    private final PipelineLocation location;
    private final Optional<FinalCheckpointStateStore> store;
    private final BooleanSupplier currentMaster;

    private volatile FinalCheckpointHandover handover;
    @Getter private volatile boolean recovering;
    @Getter private volatile boolean confirmed;
    private volatile boolean retryUnsafe;

    /** Replacement slots cannot change the execution policy of a running pipeline. */
    public void enable(SubPlan pipeline, long initializationTimestamp) {
        if (pipeline.getPipelineState() == PipelineStatus.CREATED && handover == null) {
            handover =
                    FinalCheckpointHandover.create(
                            store.orElseThrow(
                                    () ->
                                            new IllegalStateException(
                                                    "Process workers require final checkpoint state for "
                                                            + location)),
                            location,
                            initializationTimestamp,
                            pipeline::finalCheckpointExecutions);
        }
    }

    /** Defer a running pipeline's decision until its original execution IDs are available. */
    public void prepare(SubPlan pipeline) {
        if (store.isEmpty()) {
            return;
        }
        if (pipeline.getPipelineState() == PipelineStatus.CREATED) {
            restore(pipeline);
            return;
        }
        // Both execution modes share the store. Only a process allocation publishes a record
        // before deployment. Thread tasks must be able to report restore and start exactly once.
        try {
            recovering = store.get().get(location) != null;
        } catch (RuntimeException failure) {
            // Let recover() retry the read and handle an unavailable store before allowing commits.
            recovering = true;
            log.warn("Cannot determine final checkpoint ownership for {}", location, failure);
        }
    }

    /** Capture the owner before scheduling an asynchronous startup or final barrier. */
    public FinalCheckpointRecord owner() {
        FinalCheckpointHandover active = handover;
        return active == null ? null : active.current();
    }

    /** A bounded source may finish before the last task acknowledges its start. */
    public boolean canTrigger() {
        FinalCheckpointRecord owner = owner();
        return owner == null || !owner.getExecutions().isEmpty();
    }

    /** Record the executions after the entire startup handshake succeeds. */
    public void started(FinalCheckpointRecord owner) {
        handover.started(owner);
    }

    /** Capture the owner before the asynchronous checkpoint ID is resolved. */
    public FinalCheckpointRecord ownerFor(CheckpointType type) {
        return type == CheckpointType.COMPLETED_POINT_TYPE ? owner() : null;
    }

    /** Persist the unique barrier timestamp before sending anything to the workers. */
    public PendingCheckpoint begin(
            FinalCheckpointRecord owner,
            long timestamp,
            CheckpointPlan plan,
            Set<Long> unacknowledged,
            Map<Long, TaskStatistics> statistics,
            Map<ActionStateKey, ActionState> states) {
        FinalCheckpointRecord waiting = handover.begin(owner, timestamp);
        if (waiting == null) {
            throw new IllegalStateException("Lost ownership of " + location);
        }
        return new PendingFinalCheckpoint(
                location.getJobId(),
                plan,
                unacknowledged,
                statistics,
                states,
                waiting,
                handover,
                currentMaster);
    }

    /** A former owner must not invalidate the new master's record or cancel its tasks. */
    public boolean canFail() {
        return handover == null || currentMaster.getAsBoolean();
    }

    /** Describe any uncertainty about an external commit before releasing task resources. */
    public String failureMessage(String cause) {
        invalidate();
        if (preventsRetry()) {
            return cause
                    + " Final checkpoint for "
                    + location
                    + " may have committed. Check sink commits before restarting.";
        }
        return cause;
    }

    /** Resume task reports after restoring the coordinator's transient state. */
    public void resume() {
        recovering = false;
    }

    /** A failed ownership check cannot authorize another external commit. */
    public boolean preventsRetry() {
        return retryUnsafe || (handover != null && handover.preventsRetry());
    }

    /** Invalidate before cancellation releases the old task resources. */
    public void invalidate() {
        if (handover == null) {
            return;
        }
        try {
            handover.invalidate();
        } catch (RuntimeException failure) {
            retryUnsafe = true;
            log.error("Cannot invalidate final checkpoint for {}", location, failure);
        }
    }

    /** Clear only tracked executions. Thread-only pipelines retain their existing reset path. */
    public boolean reset() {
        if (handover == null) {
            return false;
        }
        handover.invalidate();
        handover.reset();
        confirmed = false;
        return true;
    }

    private FinalCheckpointStatus restore(SubPlan pipeline) {
        handover =
                FinalCheckpointHandover.restore(
                        store.orElseThrow(), location, pipeline::finalCheckpointExecutions);
        if (handover == null) {
            return FinalCheckpointStatus.OPEN;
        }
        return handover.takeover();
    }

    /**
     * Resolve the final checkpoint before any vertex can report completion. Only an explicit job
     * cancellation takes precedence over an uncertain external commit.
     *
     * @return the coordinator outcome, or RUNNING to use normal pipeline recovery
     */
    public CheckpointCoordinatorState recover(
            SubPlan pipeline, boolean healthy, Supplier<JobStatus> jobStatus) {
        PipelineStatus status = pipeline.getPipelineState();
        FinalCheckpointStatus phase;
        boolean canceled = false;
        try {
            requireCurrentMaster();
            phase = restore(pipeline);
            if (handover == null) {
                recovering = false;
                return new CheckpointCoordinatorState(CheckpointCoordinatorStatus.RUNNING, null);
            }
            JobStatus job = jobStatus.get();
            canceled = job == JobStatus.CANCELING || job == JobStatus.CANCELED;
            if (phase == FinalCheckpointStatus.OPEN
                    && status == PipelineStatus.RUNNING
                    && !handover.startupConfirmed()) {
                // A one-shot startup report may only have reached the former master.
                handover.invalidate();
                phase = FinalCheckpointStatus.INVALID;
            }
        } catch (RuntimeException failure) {
            requireCurrentMaster();
            retryUnsafe = true;
            log.error("Cannot recover final checkpoint for {}", location, failure);
            if (!canceled) {
                recovering = false;
                return failed(failure.toString());
            }
            phase = FinalCheckpointStatus.UNCERTAIN;
        }
        requireCurrentMaster();
        if (canceled) {
            recovering = false;
            return new CheckpointCoordinatorState(CheckpointCoordinatorStatus.CANCELED, null);
        }
        if (phase == FinalCheckpointStatus.OPEN
                && (status != PipelineStatus.RUNNING || !pipeline.allVerticesFinished())) {
            recovering = status == PipelineStatus.RUNNING;
            return new CheckpointCoordinatorState(CheckpointCoordinatorStatus.RUNNING, null);
        }
        recovering = false;
        if (phase == FinalCheckpointStatus.CONFIRMED
                && status == PipelineStatus.RUNNING
                && healthy) {
            confirmed = true;
            return new CheckpointCoordinatorState(CheckpointCoordinatorStatus.FINISHED, null);
        }
        return failed(phase.name());
    }

    private CheckpointCoordinatorState failed(String cause) {
        String message = "Cannot resume final checkpoint for " + location + " (" + cause + ")";
        if (preventsRetry()) {
            message += ". Check sink commits before restarting.";
        }
        return new CheckpointCoordinatorState(CheckpointCoordinatorStatus.FAILED, message);
    }

    private void requireCurrentMaster() {
        if (!currentMaster.getAsBoolean()) {
            throw new CancellationException("Leadership lost for " + location);
        }
    }
}
