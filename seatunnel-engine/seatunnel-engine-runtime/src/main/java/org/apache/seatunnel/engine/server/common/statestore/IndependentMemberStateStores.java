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

import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.JobGraphInfo;
import org.apache.seatunnel.engine.core.job.JobGraphSnapshot;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobHistory.JobState;
import org.apache.seatunnel.engine.server.master.JobHistory.JobStateSnapshot;
import org.apache.seatunnel.engine.server.master.cleanup.PendingJobCleanup;
import org.apache.seatunnel.engine.server.master.cleanup.PendingPipelineCleanup;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.store.CheckpointControlStore;
import org.apache.seatunnel.engine.store.ConnectorJarRefCountStore;
import org.apache.seatunnel.engine.store.JobInfoStateStore;
import org.apache.seatunnel.engine.store.JobRegistration;
import org.apache.seatunnel.engine.store.JobStateStore;
import org.apache.seatunnel.engine.store.LocalStoreStatistics;
import org.apache.seatunnel.engine.store.MemberStateStoreProvider;
import org.apache.seatunnel.engine.store.SlotProfileStateStore;
import org.apache.seatunnel.engine.store.StateTimestampStateStore;

import java.util.List;
import java.util.Optional;

/** Supplies the 3.1 member-facing store types over a backend built against the Store API. */
public final class IndependentMemberStateStores implements EngineStateStores {
    private final org.apache.seatunnel.engine.store.EngineStateStores<
                    PendingJobCleanup, PendingPipelineCleanup, JobState, JobGraphInfo>
            stores;
    private final AuxiliaryStateStores auxiliary;
    private final CounterStateStore<String> workerErrorCounters;

    /** Opens all families from the configured provider. The member closes the returned handle. */
    public static EngineStateStores open(
            EngineConfig config,
            ZetaClusterBackend membership,
            CounterStateStore<String> workerErrorCounters) {
        MemberStateStoreProvider.Context<
                        PendingJobCleanup, PendingPipelineCleanup, JobState, JobGraphInfo>
                context =
                        new MemberStateStoreProvider.Context<>(
                                membership.localEndpoint(),
                                membership::coordinatorEndpoint,
                                membership::isLocalCoordinator,
                                config.getJobMetricsPartitionCount(),
                                config.getStoreOptions(),
                                PendingJobCleanup.class,
                                PendingPipelineCleanup.class,
                                JobStateSnapshot.class,
                                JobGraphSnapshot.class,
                                JobState::getJobStatus,
                                JobState::getJobId);
        org.apache.seatunnel.engine.store.EngineStateStores<
                        PendingJobCleanup, PendingPipelineCleanup, JobState, JobGraphInfo>
                stores = MemberStateStoreProvider.load(config.getStoreBackend()).open(context);
        try {
            return new IndependentMemberStateStores(stores, workerErrorCounters);
        } catch (RuntimeException | Error failure) {
            stores.close();
            throw failure;
        }
    }

    private IndependentMemberStateStores(
            org.apache.seatunnel.engine.store.EngineStateStores<
                            PendingJobCleanup, PendingPipelineCleanup, JobState, JobGraphInfo>
                    stores,
            CounterStateStore<String> workerErrorCounters) {
        this.stores = stores;
        this.workerErrorCounters = workerErrorCounters;
        this.auxiliary =
                new DefaultAuxiliaryStateStores(
                        stores.metricsSnapshotStore(),
                        stores::checkpointOverviewStateStore,
                        null,
                        stores.finishedJobStateStore(),
                        stores.finishedJobMetricsStore(),
                        stores.finishedJobDAGInfoStore());
    }

    @Override
    public String backendIdentifier() {
        return stores.backendIdentifier();
    }

    @Override
    public List<String> localStatisticsNames() {
        return stores.localStatisticsNames();
    }

    @Override
    public Optional<LocalStoreStatistics> localStatistics(String name) {
        return stores.localStatistics(name);
    }

    @Override
    public AuthoritativeStateStores<PendingJobCleanup, PendingPipelineCleanup> authoritative() {
        return stores.authoritative();
    }

    /** Worker error handlers can outlive an election. Each operation resolves the current owner. */
    @Override
    public CounterStateStore<String> errorHandlerCounterStore() {
        return workerErrorCounters;
    }

    @Override
    public AuxiliaryStateStores auxiliary() {
        return auxiliary;
    }

    @Override
    public CheckpointControlStore<TaskLocation, TaskGroupLocation> checkpointControlStore(
            long jobId, int pipelineId) {
        return stores.checkpointControlStore(jobId, pipelineId);
    }

    @Override
    public JobStateStore jobStateStore() {
        return stores.jobStateStore();
    }

    @Override
    public StateTimestampStateStore stateTimestampStateStore() {
        return stores.stateTimestampStateStore();
    }

    @Override
    public JobInfoStateStore<JobRegistration> jobInfoStateStore() {
        return stores.jobInfoStateStore();
    }

    @Override
    public SlotProfileStateStore<PipelineLocation, TaskGroupLocation, SlotAllocation>
            slotProfileStateStore() {
        return stores.slotProfileStateStore();
    }

    @Override
    public ConnectorJarRefCountStore<ConnectorJarIdentifier> connectorJarRefCountStore() {
        return stores.connectorJarRefCountStore();
    }

    @Override
    public void close() {
        stores.close();
    }
}
