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

package org.apache.seatunnel.engine.store;

import org.apache.seatunnel.engine.server.common.statestore.StateStore;

import java.util.Set;
import java.util.function.BiFunction;

/**
 * Store for the runtime state of running jobs, pipelines and tasks.
 *
 * <p>A key is a job id, a pipeline location or a task group location, and the value is the
 * corresponding {@code JobStatus}, {@code PipelineStatus} or {@code ExecutionState}. The same store
 * also holds the checkpoint coordinator status and progress entries, which is why both key and
 * value types stay {@link Object}.
 *
 * <p>A replacement coordinator combines these state entries with the job's submitted information
 * and slot assignments to reconstruct execution.
 */
public interface JobStateStore extends StateStore<Object, Object> {

    /**
     * Replaces the entry without returning the previous value.
     *
     * <p>State transitions write a new value whose previous value is never read. Backends that
     * cannot distinguish {@code set} from {@code put} keep the default implementation.
     *
     * @param key state key
     * @param value new state
     */
    default void set(Object key, Object value) {
        put(key, value);
    }

    /**
     * Atomically computes a new value from the current one.
     *
     * <p>Checkpoint progress entries are merged concurrently by several members, so this operation
     * must be atomic for the key. The callback receives null for an absent entry; a null result
     * leaves the key absent. A backend may reevaluate the callback under contention, so it should
     * only calculate the new value.
     *
     * @param key state key
     * @param remappingFunction function receiving the key and the current value
     * @return the new value, or {@code null} if the entry was removed
     */
    Object compute(Object key, BiFunction<Object, Object, Object> remappingFunction);

    /**
     * Returns every key currently stored.
     *
     * <p>Zombie cleanup uses this to find the entries that belong to one job.
     *
     * @return stored keys
     */
    Set<Object> keys();
}
