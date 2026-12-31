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

package org.apache.seatunnel.engine.server.checkpoint;

import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import com.hazelcast.map.IMap;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

/**
 * One conditional record per live pipeline. Only the owner of the exact pending barrier may issue
 * completion notifications. Once a sink may have committed, losing its reply is not permission to
 * execute the pipeline again.
 */
public final class FinalCheckpointHandover {
    static String key(long jobId, int pipelineId) {
        return "checkpoint_state_" + jobId + "_" + pipelineId + "_handover";
    }

    /**
     * Check the exact execution before a delayed final barrier can prepare a writer transaction.
     */
    public static boolean acceptsBarrier(
            IMap<Object, Object> states,
            TaskGroupLocation group,
            long executionId,
            long timestamp) {
        Object stored = states.get(key(group.getJobId(), group.getPipelineId()));
        if (stored == null) {
            // A pre-upgrade job has no handover key and retains its original barrier contract.
            return true;
        }
        Entry current = new Entry(stored);
        return current.phase == Phase.WAITING_ACK
                && current.timestamp == timestamp
                && current.executions().contains(group.getTaskGroupId() + ":" + executionId);
    }

    enum Phase {
        OPEN,
        WAITING_ACK,
        NOTIFYING,
        CONFIRMED,
        UNCERTAIN,
        INVALID
    }

    private final String key;
    private final IMap<Object, Object> states;
    private final SubPlan pipeline;
    private final AtomicReference<Entry> current;
    private volatile boolean fenced;

    private FinalCheckpointHandover(
            String key, IMap<Object, Object> states, SubPlan pipeline, Entry entry) {
        this.key = key;
        this.states = states;
        this.pipeline = pipeline;
        this.current = new AtomicReference<>(entry);
    }

    /** Older jobs have no record. A takeover must never initialize a cleaned key. */
    static FinalCheckpointHandover open(
            String key, IMap<Object, Object> states, SubPlan pipeline, boolean takeover) {
        Entry entry;
        if (takeover) {
            Object stored = states.get(key);
            if (stored == null) {
                return null;
            }
            entry = new Entry(stored);
        } else {
            entry = new Entry(Phase.OPEN, 0, List.of());
            Object existing;
            try {
                existing = states.putIfAbsent(key, entry.value);
            } catch (RuntimeException failure) {
                if (!entry.value.equals(states.get(key))) {
                    throw failure;
                }
                existing = null;
            }
            if (existing != null) {
                throw new IllegalStateException("Already running: " + key);
            }
        }
        return new FinalCheckpointHandover(key, states, pipeline, entry);
    }

    Entry current() {
        return current.get();
    }

    boolean preventsRetry() {
        Phase phase = current().phase;
        return fenced
                || phase == Phase.CONFIRMED
                || phase == Phase.NOTIFYING
                || phase == Phase.UNCERTAIN;
    }

    /** Return the action for the new owner before any recovered vertex can finish. */
    Phase takeover() {
        for (; ; ) {
            Entry previous = current();
            switch (previous.phase) {
                case OPEN:
                    if (replace(
                            previous,
                            new Entry(Phase.OPEN, previous.timestamp, previous.executions()))) {
                        return Phase.OPEN;
                    }
                    break;
                case WAITING_ACK:
                case INVALID:
                    if (replace(
                            previous,
                            new Entry(Phase.INVALID, previous.timestamp, previous.executions()))) {
                        return Phase.INVALID;
                    }
                    break;
                case NOTIFYING:
                    if (replace(previous, previous.next(Phase.UNCERTAIN))) {
                        return Phase.UNCERTAIN;
                    }
                    break;
                case CONFIRMED:
                    return previous.executions().equals(pipeline.finalCheckpointExecutions())
                            ? Phase.CONFIRMED
                            : Phase.UNCERTAIN;
                default:
                    return previous.phase;
            }
            if (fenced) {
                throw new IllegalStateException("Superseded checkpoint owner: " + key);
            }
        }
    }

    // Deployment alone puts a vertex in RUNNING. Only the start RPCs prove that every
    // WAITING_RESTORE and READY_START handshake for this execution actually finished.
    void started(Entry owner) {
        List<String> executions = pipeline.finalCheckpointExecutions();
        if (owner.phase != Phase.OPEN
                || executions.isEmpty()
                || !replace(
                        owner, new Entry(owner.owner(), Phase.OPEN, owner.timestamp, executions))) {
            throw new IllegalStateException("Could not confirm task startup for " + key);
        }
    }

    boolean startupConfirmed() {
        List<String> executions = current().executions();
        return !executions.isEmpty() && executions.equals(pipeline.finalCheckpointExecutions());
    }

    Entry begin(Entry owner, long now) {
        if (owner.phase != Phase.OPEN) {
            throw new IllegalStateException(
                    "Cannot start final checkpoint in " + owner.phase + " for " + key);
        }
        List<String> executions = pipeline.finalCheckpointExecutions();
        if (executions.isEmpty() || !executions.equals(owner.executions())) {
            throw new IllegalStateException("Unconfirmed execution identities for " + key);
        }
        Entry waiting =
                new Entry(
                        owner.owner(),
                        Phase.WAITING_ACK,
                        Math.max(now, Math.addExact(owner.timestamp, 1)),
                        executions);
        return replace(owner, waiting) ? waiting : null;
    }

    Entry notifying(Entry waiting) {
        Entry next = waiting.next(Phase.NOTIFYING);
        return waiting.phase == Phase.WAITING_ACK && replace(waiting, next) ? next : null;
    }

    boolean confirm(Entry notifying) {
        return notifying.phase == Phase.NOTIFYING
                && replace(notifying, notifying.next(Phase.CONFIRMED));
    }

    /** A cancel or failure after notification started cannot turn into a retryable failure. */
    void invalidate() {
        for (; ; ) {
            Entry previous = current();
            if (previous.phase == Phase.CONFIRMED
                    || previous.phase == Phase.UNCERTAIN
                    || previous.phase == Phase.INVALID) {
                return;
            }
            Phase next = previous.phase == Phase.NOTIFYING ? Phase.UNCERTAIN : Phase.INVALID;
            if (replace(previous, previous.next(next)) || fenced) {
                return;
            }
        }
    }

    void reset() {
        Entry previous = current();
        if (preventsRetry()
                || !replace(previous, new Entry(Phase.OPEN, previous.timestamp, List.of()))) {
            throw new IllegalStateException("Cannot restart final checkpoint for " + key);
        }
    }

    private boolean replace(Entry expected, Entry next) {
        if (fenced || current() != expected) {
            return false;
        }
        boolean updated;
        try {
            updated = states.replace(key, expected.value, next.value);
        } catch (RuntimeException failure) {
            // The map write may have succeeded even though the caller lost the reply.
            if (!next.value.equals(states.get(key))) {
                throw failure;
            }
            updated = true;
        }
        if (updated) {
            current.compareAndSet(expected, next);
            return current() == next;
        }
        // Cancellation can race with publication between the map CAS and local publication.
        // Follow the winning phase only within the same attempt, never across ownership changes.
        Entry winner = new Entry(states.get(key));
        if (!winner.owner().equals(expected.owner())) {
            if (current() == expected) {
                fenced = true;
            }
        } else {
            current.compareAndSet(expected, winner);
        }
        return false;
    }

    /** Use only built-in values in the running-job map. Each transition has a unique write ID. */
    static final class Entry {
        private static final int OWNER = 0;
        private static final int WRITE_ID = 1;
        private static final int PHASE = 2;
        private static final int TIMESTAMP = 3;
        private static final int EXECUTIONS = 4;
        final Phase phase;
        final long timestamp;
        private final List<String> value;

        Entry(Phase phase, long timestamp, List<String> executions) {
            this(UUID.randomUUID().toString(), phase, timestamp, executions);
        }

        Entry(String owner, Phase phase, long timestamp, List<String> executions) {
            this.phase = phase;
            this.timestamp = timestamp;
            value = new ArrayList<>();
            value.add(owner);
            value.add(UUID.randomUUID().toString());
            value.add(phase.name());
            value.add(Long.toString(timestamp));
            value.addAll(executions);
        }

        @SuppressWarnings("unchecked")
        Entry(Object stored) {
            if (!(stored instanceof List)
                    || ((List<?>) stored).size() < EXECUTIONS
                    || !((List<?>) stored).stream().allMatch(String.class::isInstance)) {
                throw new IllegalStateException("Missing or invalid final checkpoint handover");
            }
            value = (List<String>) stored;
            phase = Phase.valueOf(value.get(PHASE));
            timestamp = Long.parseLong(value.get(TIMESTAMP));
            if (value.get(OWNER).isEmpty()
                    || value.get(WRITE_ID).isEmpty()
                    || (phase != Phase.OPEN && phase != Phase.INVALID && executions().isEmpty())) {
                throw new IllegalStateException("Invalid final checkpoint identity in " + phase);
            }
        }

        String owner() {
            return value.get(OWNER);
        }

        List<String> executions() {
            return value.subList(EXECUTIONS, value.size());
        }

        Entry next(Phase target) {
            return new Entry(owner(), target, timestamp, executions());
        }
    }
}
