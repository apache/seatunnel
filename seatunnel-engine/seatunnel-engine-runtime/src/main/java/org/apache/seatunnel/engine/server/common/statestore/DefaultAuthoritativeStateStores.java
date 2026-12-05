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
import org.apache.seatunnel.engine.server.master.cleanup.PendingJobCleanup;
import org.apache.seatunnel.engine.server.master.cleanup.PendingPipelineCleanup;
import org.apache.seatunnel.engine.store.CleanupStateStore;

import java.util.Objects;

/** Default immutable implementation of {@link AuthoritativeStateStores}. */
public class DefaultAuthoritativeStateStores
        implements AuthoritativeStateStores<PendingJobCleanup, PendingPipelineCleanup> {

    private final CounterStateStore<String> checkpointCounterStore;
    private final CounterStateStore<String> errorHandlerCounterStore;
    private final CleanupStateStore<Long, PendingJobCleanup> jobCleanupStateStore;
    private final CleanupStateStore<PipelineLocation, PendingPipelineCleanup>
            pipelineCleanupStateStore;

    /** Compatibility constructor for the counter-only bundle exposed in 3.1.0. */
    public DefaultAuthoritativeStateStores(
            CounterStateStore<String> checkpointCounterStore,
            CounterStateStore<String> errorHandlerCounterStore) {
        this.checkpointCounterStore =
                Objects.requireNonNull(checkpointCounterStore, "checkpointCounterStore");
        this.errorHandlerCounterStore =
                Objects.requireNonNull(errorHandlerCounterStore, "errorHandlerCounterStore");
        this.jobCleanupStateStore = null;
        this.pipelineCleanupStateStore = null;
    }

    public DefaultAuthoritativeStateStores(
            CounterStateStore<String> checkpointCounterStore,
            CounterStateStore<String> errorHandlerCounterStore,
            CleanupStateStore<Long, PendingJobCleanup> jobCleanupStateStore,
            CleanupStateStore<PipelineLocation, PendingPipelineCleanup> pipelineCleanupStateStore) {
        this.checkpointCounterStore =
                Objects.requireNonNull(checkpointCounterStore, "checkpointCounterStore");
        this.errorHandlerCounterStore =
                Objects.requireNonNull(errorHandlerCounterStore, "errorHandlerCounterStore");
        this.jobCleanupStateStore =
                Objects.requireNonNull(jobCleanupStateStore, "jobCleanupStateStore");
        this.pipelineCleanupStateStore =
                Objects.requireNonNull(pipelineCleanupStateStore, "pipelineCleanupStateStore");
    }

    @Override
    public CounterStateStore<String> checkpointCounterStore() {
        return checkpointCounterStore;
    }

    @Override
    public CounterStateStore<String> errorHandlerCounterStore() {
        return errorHandlerCounterStore;
    }

    @Override
    public CleanupStateStore<Long, PendingJobCleanup> jobCleanupStateStore() {
        if (jobCleanupStateStore == null) {
            throw new IllegalStateException("The counter-only bundle has no cleanup stores");
        }
        return jobCleanupStateStore;
    }

    @Override
    public CleanupStateStore<PipelineLocation, PendingPipelineCleanup> pipelineCleanupStateStore() {
        if (pipelineCleanupStateStore == null) {
            throw new IllegalStateException("The counter-only bundle has no cleanup stores");
        }
        return pipelineCleanupStateStore;
    }
}
