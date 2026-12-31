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

package org.apache.seatunnel.engine.server.dag.physical;

import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.ExceptionUtil;

import com.hazelcast.map.IMap;
import lombok.Getter;
import lombok.SneakyThrows;

import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * One stop-with-savepoint decision per job execution. Pipeline snapshots alone cannot tell a
 * successor whether all coordinators suspended for the same request. The receipt is stored with the
 * job state and removed by the same delayed cleanup.
 */
final class SavepointHandover {
    enum Phase {
        PREPARED,
        ISSUED,
        WITHDRAWN,
        CONFIRMED,
        UNCERTAIN
    }

    private final IMap<Object, Object> states;
    private final long jobId;
    @Getter private final String key;
    private final BooleanSupplier active;
    private final Consumer<JobStatus> timestamp;

    SavepointHandover(
            IMap<Object, Object> states,
            long jobId,
            long registrationId,
            BooleanSupplier active,
            Consumer<JobStatus> timestamp) {
        this.states = states;
        this.jobId = jobId;
        this.key = "checkpoint_state_" + jobId + "_savepoint_" + registrationId;
        this.active = active;
        this.timestamp = timestamp;
    }

    void prepare(UUID request) {
        decide(
                () -> {
                    Object previous = states.get(key);
                    String prepared = receipt(request, Phase.PREPARED);
                    if (states.get(jobId) == JobStatus.DOING_SAVEPOINT
                            && prepared.equals(previous)) {
                        return true;
                    }
                    if (states.get(jobId) != JobStatus.RUNNING
                            || (previous != null
                                    && phase(previous) != Phase.WITHDRAWN
                                    && phase(previous) != Phase.PREPARED)) {
                        throw new SeaTunnelEngineException("Cannot prepare savepoint for " + key);
                    }
                    // A former master may have stopped between these two writes.
                    if (!prepared.equals(previous)) {
                        replace(key, previous, prepared);
                    }
                    transition(JobStatus.RUNNING, JobStatus.DOING_SAVEPOINT);
                    return true;
                });
    }

    void issue(UUID request) {
        decide(
                () -> {
                    if (states.get(jobId) != JobStatus.DOING_SAVEPOINT) {
                        throw new SeaTunnelEngineException("Savepoint stopped for " + key);
                    }
                    replace(key, receipt(request, Phase.PREPARED), receipt(request, Phase.ISSUED));
                    return true;
                });
    }

    /** Only this request can confirm the stop or withdraw an entirely rejected fan-out. */
    boolean resolve(UUID request, Phase outcome) {
        return decide(
                () -> {
                    Object current = states.get(key);
                    Object status = states.get(jobId);
                    if (status != JobStatus.DOING_SAVEPOINT) {
                        return status == target(outcome)
                                && receipt(request, outcome).equals(current);
                    }
                    if (!receipt(request, outcome).equals(current)) {
                        if (!receipt(request, Phase.ISSUED).equals(current)) {
                            return false;
                        }
                        replace(key, current, receipt(request, outcome));
                    }
                    transition(JobStatus.DOING_SAVEPOINT, target(outcome));
                    return true;
                });
    }

    /** A later ordinary pipeline failure must not be attributed to a withdrawn request. */
    boolean hasOutstandingRequest() {
        Object current = states.get(key);
        return current != null && phase(current) != Phase.WITHDRAWN;
    }

    /** Revoke an unsent request or fence its late result. Never replay the barrier on takeover. */
    Phase recover() {
        return decide(
                () -> {
                    if (states.get(jobId) != JobStatus.DOING_SAVEPOINT) {
                        return null;
                    }
                    Object current = states.get(key);
                    Phase outcome = phase(current);
                    if (current == null) {
                        // A second election must preserve this fail-closed decision.
                        replace(key, null, receipt(UUID.randomUUID(), Phase.UNCERTAIN));
                    } else if (outcome == Phase.PREPARED || outcome == Phase.ISSUED) {
                        outcome = outcome == Phase.PREPARED ? Phase.WITHDRAWN : Phase.UNCERTAIN;
                        String token = (String) current;
                        UUID request = UUID.fromString(token.substring(0, token.indexOf('/')));
                        replace(key, current, receipt(request, outcome));
                    }
                    transition(JobStatus.DOING_SAVEPOINT, target(outcome));
                    return outcome;
                });
    }

    private static JobStatus target(Phase outcome) {
        if (outcome == Phase.CONFIRMED) {
            return JobStatus.DOING_SAVEPOINT;
        }
        return outcome == Phase.WITHDRAWN ? JobStatus.RUNNING : JobStatus.FAILING;
    }

    private void transition(JobStatus from, JobStatus to) {
        if (from != to) {
            timestamp.accept(to);
            replace(jobId, from, to);
        }
    }

    private void replace(Object name, Object from, Object to) {
        try {
            if (from == null
                    ? states.putIfAbsent(name, to) == null
                    : states.replace(name, from, to)) {
                return;
            }
        } catch (RuntimeException lostReply) {
            if (!to.equals(states.get(name))) {
                throw lostReply;
            }
            return;
        }
        if (!to.equals(states.get(name))) {
            throw new SeaTunnelEngineException("Savepoint ownership changed for " + key);
        }
    }

    /** Only state decisions run under the job lock. Notifications and barrier RPCs run outside. */
    @SneakyThrows
    private <T> T decide(Supplier<T> update) {
        return RetryUtils.retryWithException(
                () -> {
                    states.lock(jobId);
                    try {
                        if (!active.getAsBoolean()) {
                            throw new SeaTunnelEngineException(
                                    "Retired savepoint owner for " + key);
                        }
                        return update.get();
                    } finally {
                        states.unlock(jobId);
                    }
                },
                new RetryUtils.RetryMaterial(
                        Constant.OPERATION_RETRY_TIME,
                        true,
                        ExceptionUtil::isOperationNeedRetryException,
                        Constant.OPERATION_RETRY_SLEEP));
    }

    private static String receipt(UUID request, Phase phase) {
        return request + "/" + phase;
    }

    private static Phase phase(Object value) {
        if (value instanceof String) {
            String token = (String) value;
            int separator = token.indexOf('/');
            if (separator > 0) {
                try {
                    UUID request = UUID.fromString(token.substring(0, separator));
                    Phase phase = Phase.valueOf(token.substring(separator + 1));
                    if (receipt(request, phase).equals(value)) {
                        return phase;
                    }
                } catch (IllegalArgumentException malformed) {
                    // Missing or corrupted evidence cannot authorize a restart.
                }
            }
        }
        return Phase.UNCERTAIN;
    }
}
