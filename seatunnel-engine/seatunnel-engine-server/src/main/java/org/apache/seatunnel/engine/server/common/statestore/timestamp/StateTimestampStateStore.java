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

package org.apache.seatunnel.engine.server.common.statestore.timestamp;

import org.apache.seatunnel.engine.server.common.statestore.StateStore;

import java.util.Set;

/**
 * Store for the timestamp of every state a job and its pipelines have entered.
 *
 * <p>The entry value is indexed by the ordinal of the corresponding status enum, so a job entry is
 * indexed by {@code JobStatus} and a pipeline entry by {@code PipelineStatus}. Keys are either the
 * job id or a pipeline location, which is why the key type stays {@link Object}.
 *
 * <p>The store is auxiliary: a lost or stale entry can delay cleanup and make diagnostics less
 * precise, but it must never change whether a state transition happens.
 */
public interface StateTimestampStateStore extends StateStore<Object, Long[]> {

    /**
     * Replaces the entry without returning the previous value.
     *
     * <p>The engine updates an existing array in place and writes it back; the old value is never
     * read. Backends that cannot distinguish {@code set} from {@code put} keep the default.
     *
     * @param key job id or pipeline location
     * @param value timestamps indexed by state ordinal
     */
    default void set(Object key, Long[] value) {
        put(key, value);
    }

    /**
     * Returns every key currently stored.
     *
     * <p>Cleanup uses this to find the entries that belong to one job, because the key is either
     * the job id or a pipeline or task-group location.
     *
     * @return stored keys
     */
    Set<Object> keys();
}
