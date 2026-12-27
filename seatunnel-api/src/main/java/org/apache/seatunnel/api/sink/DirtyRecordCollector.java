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

package org.apache.seatunnel.api.sink;

import org.apache.seatunnel.shade.com.typesafe.config.Config;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.Serializable;

/**
 * Collects records explicitly rejected before write by a {@link DirtyDataValidator} or explicitly
 * reported by a connector through {@link SinkWriter.Context#getDirtyRecordCollector()}.
 *
 * <p>Delegate {@link SinkWriter#write(Object)} exceptions are never routed here automatically.
 * Policy instances are initialized once during job planning via {@link #init(Config)}, serialized
 * to workers, and closed via {@link #close()} on both the planning instance (after planning/sink
 * injection) and each worker instance (on normal close or abort).
 */
public interface DirtyRecordCollector extends Serializable, AutoCloseable {

    /**
     * Records one dirty record attributed to {@code subTaskIndex}. Invoked on workers when a
     * connector or validator reports an invalid record.
     */
    void collect(
            final int subTaskIndex,
            final Object dirtyRecord,
            final Throwable exception,
            final String errorMessage,
            final CatalogTable catalogTable);

    default void collect(
            final int subTaskIndex,
            final Object dirtyRecord,
            final Throwable exception,
            final String errorMessage) {
        collect(subTaskIndex, dirtyRecord, exception, errorMessage, null);
    }

    default void collect(
            final int subTaskIndex,
            final Object dirtyRecord,
            final Throwable exception,
            final CatalogTable catalogTable) {
        collect(subTaskIndex, dirtyRecord, exception, "", catalogTable);
    }

    default void collect(
            final int subTaskIndex, final Object dirtyRecord, final Throwable exception) {
        collect(subTaskIndex, dirtyRecord, exception, "", null);
    }

    /**
     * Initializes serializable policy configuration during job planning.
     *
     * <p>No worker-side initialization callback is invoked after policy serialization. Live
     * transient resources needed by a worker must be created lazily on that worker rather than
     * retained from planning; {@link #close()} must release resources owned by this instance.
     */
    default void init(Config config) throws Exception {}

    /**
     * Records a record rejected by a user validation rule before sink write. Invoked on workers via
     * {@link ValidatingDirtyRecordCollector}.
     */
    default void collectFromUserRule(
            int subTaskIndex, Object record, String errorMessage, CatalogTable catalogTable) {
        collectFromUserRule(subTaskIndex, record, null, errorMessage, catalogTable);
    }

    default void collectFromUserRule(
            int subTaskIndex,
            Object record,
            Throwable exception,
            String errorMessage,
            CatalogTable catalogTable) {
        collect(subTaskIndex, record, exception, errorMessage, catalogTable);
    }

    /**
     * Validates {@code record} before sink write and collects it when dirty. Returns {@code true}
     * when the record was rejected and must not be written to the delegate writer.
     */
    default boolean validateAndCollectIfDirty(
            int subTaskIndex, SeaTunnelRow record, CatalogTable catalogTable) {
        return false;
    }

    /**
     * Releases resources owned by this collector instance. Invoked on the planning instance after
     * sink planning completes or fails, and on each worker instance when the writer closes or
     * aborts.
     */
    @Override
    default void close() throws Exception {}

    /**
     * Returns the number of dirty records observed by this collector instance when tracked, or
     * {@code 0L} by default. Not invoked by the framework to enforce thresholds.
     */
    default long getDirtyRecordCount() {
        return 0L;
    }
}
