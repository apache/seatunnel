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

package org.apache.seatunnel.engine.server.common.statestore;

import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.store.CleanupStateStore;

/**
 * Counters and deferred cleanup records carried across coordinator handoff. A successor resumes
 * checkpoint numbering and unfinished cleanup from the values acknowledged by its predecessor.
 *
 * @param <J> record describing the work remaining to clean up one job
 * @param <P> record describing the work remaining to clean up one pipeline
 */
public interface AuthoritativeStateStores<J, P> extends AutoCloseable {

    /**
     * Returns the checkpoint ID counter store.
     *
     * <p>The engine encodes a job ID and pipeline ID into one key. Backends must preserve that key
     * so that a replacement coordinator continues the same pipeline's sequence.
     *
     * @return checkpoint counter store
     */
    CounterStateStore<String> checkpointCounterStore();

    /**
     * Returns the store for engine-level row error counters.
     *
     * <p>The current key format is versioned and scoped by job, pipeline, action, stage and counter
     * name.
     *
     * @return error handler counter store
     */
    CounterStateStore<String> errorHandlerCounterStore();

    /**
     * Returns the store for deferred job cleanups.
     *
     * @return job cleanup store
     */
    default CleanupStateStore<Long, J> jobCleanupStateStore() {
        throw new UnsupportedOperationException(
                "This backend does not provide jobCleanupStateStore");
    }

    /**
     * Returns the store for deferred pipeline cleanups.
     *
     * @return pipeline cleanup store
     */
    default CleanupStateStore<PipelineLocation, P> pipelineCleanupStateStore() {
        throw new UnsupportedOperationException(
                "This backend does not provide pipelineCleanupStateStore");
    }

    /**
     * Releases resources owned by authoritative stores.
     *
     * <p>Implementations that only wrap non-closeable stores may keep the default no-op behavior.
     */
    @Override
    default void close() {
        // no-op
    }
}
