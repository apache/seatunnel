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

import org.apache.seatunnel.engine.server.common.statestore.checkpoint.FinalCheckpointStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Coordinates the final barrier for one pipeline. Asynchronous callbacks capture the current
 * revision before they start. A callback can advance that revision once, only while it is current.
 */
public final class FinalCheckpointHandover {
    private final FinalCheckpointStateStore store;
    private final PipelineLocation pipeline;
    private final Supplier<Map<Long, Long>> deployments;
    private final AtomicReference<FinalCheckpointRecord> current;
    private volatile boolean fenced;

    private FinalCheckpointHandover(
            FinalCheckpointStateStore store,
            PipelineLocation pipeline,
            Supplier<Map<Long, Long>> deployments,
            FinalCheckpointRecord initial) {
        this.store = store;
        this.pipeline = pipeline;
        this.deployments = deployments;
        this.current = new AtomicReference<>(initial);
    }

    /** Publish the first owner before starting any tasks of a new job. */
    public static FinalCheckpointHandover create(
            FinalCheckpointStateStore store,
            PipelineLocation pipeline,
            long initializationTimestamp,
            Supplier<Map<Long, Long>> deployments) {
        FinalCheckpointRecord initial = FinalCheckpointRecord.open(initializationTimestamp, 0);
        if (!store.create(pipeline, initial)) {
            throw new IllegalStateException("Final checkpoint already exists for " + pipeline);
        }
        return new FinalCheckpointHandover(store, pipeline, deployments, initial);
    }

    /** Load the previous owner without creating a record for a legacy or cleaned pipeline. */
    public static FinalCheckpointHandover restore(
            FinalCheckpointStateStore store,
            PipelineLocation pipeline,
            Supplier<Map<Long, Long>> deployments) {
        FinalCheckpointRecord previous = store.get(pipeline);
        if (previous == null) {
            return null;
        }
        return new FinalCheckpointHandover(store, pipeline, deployments, previous);
    }

    /** Return the revision that a start, barrier or completion callback must still own. */
    public FinalCheckpointRecord current() {
        return current.get();
    }

    /** A previous master or an attempt that may have committed cannot start another execution. */
    public boolean preventsRetry() {
        return fenced || current().getStatus().preventsRetry();
    }

    /**
     * Claim a surviving pipeline before resuming its tasks. A confirmed commit is reusable only
     * with the original executions. An interrupted notification cannot be replayed.
     *
     * @return the status the new master must use for the recovery decision
     */
    public FinalCheckpointStatus takeover() {
        while (!fenced) {
            FinalCheckpointRecord previous = current();
            if (previous.getStatus() == FinalCheckpointStatus.CONFIRMED
                    && !previous.getExecutions().equals(deployments.get())) {
                return FinalCheckpointStatus.UNCERTAIN;
            }
            if (previous.getStatus() == FinalCheckpointStatus.CONFIRMED
                    || previous.getStatus() == FinalCheckpointStatus.UNCERTAIN) {
                return previous.getStatus();
            }
            FinalCheckpointRecord next = previous.takeover();
            if (publish(previous, next)) {
                return next.getStatus();
            }
        }
        throw new IllegalStateException("Superseded checkpoint owner: " + pipeline);
    }

    /** Record the executions that acknowledged restore and start before triggering any barrier. */
    public void started(FinalCheckpointRecord owner) {
        Map<Long, Long> executions = deployments.get();
        if (owner.getStatus() != FinalCheckpointStatus.OPEN
                || executions.isEmpty()
                || !publish(owner, owner.started(executions))) {
            throw new IllegalStateException("Cannot confirm task startup for " + pipeline);
        }
    }

    /** Whether the current executions completed the entire startup handshake. */
    public boolean startupConfirmed() {
        Map<Long, Long> executions = current().getExecutions();
        return !executions.isEmpty() && executions.equals(deployments.get());
    }

    /** Publish the barrier before sending it. A concurrent change of owner cancels the trigger. */
    public FinalCheckpointRecord begin(FinalCheckpointRecord owner, long now) {
        if (owner.getStatus() != FinalCheckpointStatus.OPEN
                || owner.getExecutions().isEmpty()
                || !owner.getExecutions().equals(deployments.get())) {
            throw new IllegalStateException("Cannot start final checkpoint for " + pipeline);
        }
        FinalCheckpointRecord waiting = owner.begin(now);
        return publish(owner, waiting) ? waiting : null;
    }

    /** Claim notification once for the acknowledged barrier. A stale callback cannot commit. */
    public FinalCheckpointRecord notifying(FinalCheckpointRecord waiting) {
        if (waiting.getStatus() != FinalCheckpointStatus.WAITING_ACK || waiting != current()) {
            return null;
        }
        FinalCheckpointRecord next = waiting.transitionTo(FinalCheckpointStatus.NOTIFYING);
        return publish(waiting, next) ? next : null;
    }

    /** Confirm only after all task notifications have returned successfully. */
    public boolean confirm(FinalCheckpointRecord notifying) {
        return notifying.getStatus() == FinalCheckpointStatus.NOTIFYING
                && publish(notifying, notifying.transitionTo(FinalCheckpointStatus.CONFIRMED));
    }

    /** Follow a racing notification to its latest status before deciding whether retry is safe. */
    public void invalidate() {
        while (!fenced) {
            FinalCheckpointRecord previous = current();
            FinalCheckpointStatus next = previous.getStatus().interrupted();
            if (next == previous.getStatus() || publish(previous, previous.transitionTo(next))) {
                return;
            }
        }
    }

    /** Start a fresh execution only if the previous attempt stopped before commit. */
    public void reset() {
        FinalCheckpointRecord previous = current();
        if (previous.getStatus() != FinalCheckpointStatus.INVALID
                || !publish(
                        previous,
                        FinalCheckpointRecord.open(
                                previous.getInitializationTimestamp(), previous.getTimestamp()))) {
            throw new IllegalStateException("Cannot restart final checkpoint for " + pipeline);
        }
    }

    /**
     * No local lock spans a map call. Cancellation may observe a successful write before its caller
     * updates the local revision. Follow that write only within the same ownership epoch.
     */
    private boolean publish(FinalCheckpointRecord expected, FinalCheckpointRecord next) {
        if (fenced || current() != expected) {
            return false;
        }
        if (store.replace(pipeline, expected, next)) {
            return current.compareAndSet(expected, next);
        }
        FinalCheckpointRecord winner = store.get(pipeline);
        if (winner != null && expected.getOwnerId().equals(winner.getOwnerId())) {
            current.compareAndSet(expected, winner);
        } else if (current() == expected) {
            fenced = true;
        }
        return false;
    }
}
