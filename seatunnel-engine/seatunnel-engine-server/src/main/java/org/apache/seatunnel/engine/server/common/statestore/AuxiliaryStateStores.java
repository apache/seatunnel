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

import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.connectorjar.ConnectorJarRefCountStore;
import org.apache.seatunnel.engine.server.common.statestore.finished.FinishedJobDAGInfoStore;
import org.apache.seatunnel.engine.server.common.statestore.finished.FinishedJobMetricsStore;
import org.apache.seatunnel.engine.server.common.statestore.finished.FinishedJobStateStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.common.statestore.timestamp.StateTimestampStateStore;

/**
 * Bundle of state that is closer to observability, recent history, or cleanup than to failover
 * correctness.
 *
 * <p>This group collects states that can often tolerate more staleness, or for which limited loss
 * is less likely to break system correctness immediately.
 */
public interface AuxiliaryStateStores extends AutoCloseable {
    /**
     * Returns the store for runtime task metrics snapshots.
     *
     * @return metrics snapshot store
     */
    MetricsSnapshotStateStore metricsSnapshotStore();

    /**
     * Returns the store for checkpoint overviews.
     *
     * @return checkpoint overview state store
     */
    CheckpointOverviewStateStore checkpointOverviewStateStore();

    /**
     * Returns the store for the timestamps at which a job and its pipelines entered a state.
     *
     * @return state timestamp store
     */
    StateTimestampStateStore stateTimestampStateStore();

    /**
     * Returns the store for retained finished job states.
     *
     * @return finished job state store
     */
    FinishedJobStateStore finishedJobStateStore();

    /**
     * Returns the store for retained finished job metrics.
     *
     * @return finished job metrics store
     */
    FinishedJobMetricsStore finishedJobMetricsStore();

    /**
     * Returns the store for retained finished job DAG information.
     *
     * @return finished job DAG info store
     */
    FinishedJobDAGInfoStore finishedJobDAGInfoStore();

    /**
     * Returns the store for shared connector jar reference counters.
     *
     * @return connector jar reference counter store
     */
    ConnectorJarRefCountStore connectorJarRefCountStore();

    /**
     * Releases resources owned by auxiliary stores.
     *
     * <p>Implementations that only wrap non-closeable stores may keep the default no-op behavior.
     */
    @Override
    default void close() {
        // no-op
    }
}
