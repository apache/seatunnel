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

import org.apache.seatunnel.engine.server.common.statestore.cleanup.CleanupStateStore;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.common.statestore.jobinfo.JobInfoStateStore;
import org.apache.seatunnel.engine.server.common.statestore.jobstate.JobStateStore;
import org.apache.seatunnel.engine.server.common.statestore.slot.SlotProfileStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.master.cleanup.JobCleanupRecord;
import org.apache.seatunnel.engine.server.master.cleanup.PipelineCleanupRecord;

import java.util.Objects;

/** Default immutable implementation of {@link AuthoritativeStateStores}. */
public class DefaultAuthoritativeStateStores implements AuthoritativeStateStores {

    private final CounterStateStore<String> checkpointCounterStore;
    private final CounterStateStore<String> errorHandlerCounterStore;
    private final CleanupStateStore<Long, JobCleanupRecord> jobCleanupStateStore;
    private final CleanupStateStore<PipelineLocation, PipelineCleanupRecord>
            pipelineCleanupStateStore;
    private final JobStateStore jobStateStore;
    private final JobInfoStateStore jobInfoStateStore;
    private final SlotProfileStateStore slotProfileStateStore;

    public DefaultAuthoritativeStateStores(
            CounterStateStore<String> checkpointCounterStore,
            CounterStateStore<String> errorHandlerCounterStore,
            CleanupStateStore<Long, JobCleanupRecord> jobCleanupStateStore,
            CleanupStateStore<PipelineLocation, PipelineCleanupRecord> pipelineCleanupStateStore,
            JobStateStore jobStateStore,
            JobInfoStateStore jobInfoStateStore,
            SlotProfileStateStore slotProfileStateStore) {
        this.checkpointCounterStore =
                Objects.requireNonNull(checkpointCounterStore, "checkpointCounterStore");
        this.errorHandlerCounterStore =
                Objects.requireNonNull(errorHandlerCounterStore, "errorHandlerCounterStore");
        this.jobCleanupStateStore =
                Objects.requireNonNull(jobCleanupStateStore, "jobCleanupStateStore");
        this.pipelineCleanupStateStore =
                Objects.requireNonNull(pipelineCleanupStateStore, "pipelineCleanupStateStore");
        this.jobStateStore = Objects.requireNonNull(jobStateStore, "jobStateStore");
        this.jobInfoStateStore = Objects.requireNonNull(jobInfoStateStore, "jobInfoStateStore");
        this.slotProfileStateStore =
                Objects.requireNonNull(slotProfileStateStore, "slotProfileStateStore");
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
    public CleanupStateStore<Long, JobCleanupRecord> jobCleanupStateStore() {
        return jobCleanupStateStore;
    }

    @Override
    public CleanupStateStore<PipelineLocation, PipelineCleanupRecord> pipelineCleanupStateStore() {
        return pipelineCleanupStateStore;
    }

    @Override
    public JobStateStore jobStateStore() {
        return jobStateStore;
    }

    @Override
    public JobInfoStateStore jobInfoStateStore() {
        return jobInfoStateStore;
    }

    @Override
    public SlotProfileStateStore slotProfileStateStore() {
        return slotProfileStateStore;
    }
}
