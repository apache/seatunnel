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
    void merge(Map<T, V> snapshots);

    void removePipeline(PipelineLocation pipeline);

    boolean containsPipeline(PipelineLocation pipeline);

    /** Number of non-empty physical buckets, where an unpartitioned store has at most one. */
    int activePartitionKeyCount();

    @Override
    default void put(T task, V value) {
        merge(Collections.singletonMap(task, value));
    }

    @Override
    default V putIfAbsent(T task, V value) {
        throw new UnsupportedOperationException("Metrics reports replace the previous snapshot");
    }

    @Override
    default boolean containsKey(T task) {
        return get(task) != null;
    }

    @Override
    default boolean isEmpty() {
        return size() == 0;
    }

    /** Physical measurements on the member owning these snapshots. */
    default Optional<LocalStoreStatistics> localStatistics() {
        return Optional.empty();
    }

    @Override
    default void close() {}
}
