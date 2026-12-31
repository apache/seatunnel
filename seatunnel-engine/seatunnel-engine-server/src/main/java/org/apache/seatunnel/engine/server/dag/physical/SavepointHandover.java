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

import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.core.job.JobRunIdentity;

import com.hazelcast.map.IMap;

import java.util.UUID;
import java.util.function.Supplier;

/**
 * One conditional receipt per job run. A retry replaces only a withdrawn request. The request token
 * distinguishes a delayed response from a later savepoint in the very same run.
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
    private final String key;
    private final long jobId;

    SavepointHandover(IMap<Object, Object> states, long jobId, JobRunIdentity run) {
        this.states = states;
        this.jobId = jobId;
        this.key = key(jobId, run);
    }

    static String key(long jobId, JobRunIdentity run) {
        return "checkpoint_state_"
                + jobId
                + "_savepoint_"
                + (run.getRunId() == null ? run.getInitializationTimestamp() : run.getRunId());
    }

    /**
     * Serialize the receipt and job-status transitions for this job, including on consecutive
     * elections. Do not wait for a barrier, an execution or an external call under this lock.
     */
    <T> T decide(Supplier<T> action) {
        states.lock(jobId);
        try {
            return action.get();
        } finally {
            states.unlock(jobId);
        }
    }

    void prepare(UUID request) {
        Object previous = states.get(key);
        // A previous owner can have prepared a request before publishing DOING_SAVEPOINT.
        if (previous != null
                && phase(previous) != Phase.WITHDRAWN
                && phase(previous) != Phase.PREPARED) {
            throw new SeaTunnelEngineException("Unresolved savepoint for " + key);
        }

        String value = record(Phase.PREPARED, request);
        if (previous == null
                ? states.putIfAbsent(key, value) != null
                : !states.replace(key, previous, value)) {
            throw new SeaTunnelEngineException("Concurrent savepoint for " + key);
        }
    }

    boolean matches(Phase expected, UUID request) {
        return record(expected, request).equals(states.get(key));
    }

    boolean advance(UUID request, Phase from, Phase to) {
        String target = record(to, request);
        try {
            // Read back first. A lost write reply followed by a failed read must not
            // send the conditional write again when the next read already proves success.
            return target.equals(states.get(key))
                    || states.replace(key, record(from, request), target);
        } catch (RuntimeException lostReply) {
            if (target.equals(states.get(key))) {
                return true;
            }
            throw lostReply;
        }
    }

    /** Race the old sender or its callback exactly once. Never reissue a barrier on takeover. */
    Phase recover() {
        Object current = states.get(key);
        Phase phase = phase(current);
        if (phase != Phase.PREPARED && phase != Phase.ISSUED) {
            return phase;
        }
        Phase target = phase == Phase.PREPARED ? Phase.WITHDRAWN : Phase.UNCERTAIN;
        UUID request = UUID.fromString(current.toString().substring(phase.name().length() + 1));
        if (!advance(request, phase, target)) {
            // Never follow a newer request after losing the race for this one.
            throw new SeaTunnelEngineException("Savepoint changed during takeover of " + key);
        }
        return target;
    }

    private static String record(Phase phase, UUID request) {
        return phase.name() + "/" + request;
    }

    private static Phase phase(Object current) {
        if (current instanceof String) {
            String value = (String) current;
            int separator = value.indexOf('/');
            if (separator > 0) {
                try {
                    Phase phase = Phase.valueOf(value.substring(0, separator));
                    UUID id = UUID.fromString(value.substring(separator + 1));
                    if (record(phase, id).equals(value)) {
                        return phase;
                    }
                } catch (IllegalArgumentException malformed) {
                    // Unknown evidence cannot authorize success or another dispatch.
                }
            }
        }
        return Phase.UNCERTAIN;
    }
}
