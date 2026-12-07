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
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;

import java.util.Collections;
import java.util.Map;
import java.util.Optional;

/** Latest report per task. Replaying a report replaces only the tasks included in that report. */
public interface TaskMetricsStore<T, V> extends StateStore<T, V>, AutoCloseable {
    /**
     * Replaces the previous snapshot for each reported task. Entries for tasks absent from the
     * report keep their latest values. Concurrent reports for different tasks must preserve each
     * other. A caller reading several tasks may observe a report as it is being applied.
     */
    void merge(Map<T, V> snapshots);

    /** Removes the stored task snapshots for the given job and pipeline. */
    void removePipeline(PipelineLocation pipeline);

    /** Returns whether at least one task snapshot belongs to this pipeline. */
    boolean containsPipeline(PipelineLocation pipeline);

    /** Number of non-empty physical buckets, where an unpartitioned store has at most one. */
    int activePartitionKeyCount();

    /** Replaces the latest snapshot of one task, just as a single-entry report would. */
    @Override
    default void put(T task, V value) {
        merge(Collections.singletonMap(task, value));
    }

    /**
     * Insert-only updates are unsupported because a new metrics report replaces the preceding
     * snapshot.
     *
     * @throws UnsupportedOperationException on the default implementation
     */
    @Override
    default V putIfAbsent(T task, V value) {
        throw new UnsupportedOperationException(
                "Metrics snapshots are updated through merge semantics rather than putIfAbsent.");
    }

    /** Returns whether this task currently has a stored snapshot. */
    @Override
    default boolean containsKey(T task) {
        return get(task) != null;
    }

    /** Returns true when this store holds no task snapshots. */
    @Override
    default boolean isEmpty() {
        return size() == 0;
    }

    /** Physical measurements on the member owning these snapshots. */
    default Optional<LocalStoreStatistics> localStatistics() {
        return Optional.empty();
    }

    /**
     * Releases resources held by this metrics store. Backends sharing a longer-lived store may
     * leave this operation empty.
     */
    @Override
    default void close() {}
}
