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

package org.apache.seatunnel.engine.server.common.statestore.hazelcast;

import org.apache.seatunnel.shade.com.google.common.base.Suppliers;

import org.apache.seatunnel.engine.compat.hazelcast.WireTaskLocation;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.JobRegistration;
import org.apache.seatunnel.engine.core.job.RefCount;
import org.apache.seatunnel.engine.server.common.statestore.AuthoritativeStateStores;
import org.apache.seatunnel.engine.server.common.statestore.AuxiliaryStateStores;
import org.apache.seatunnel.engine.server.common.statestore.DefaultAuthoritativeStateStores;
import org.apache.seatunnel.engine.server.common.statestore.DefaultAuxiliaryStateStores;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.hazelcast.HazelcastMetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobStatusCountAggregator;
import org.apache.seatunnel.engine.server.master.cleanup.JobCleanupRecord;
import org.apache.seatunnel.engine.server.master.cleanup.PendingJobCleanup;
import org.apache.seatunnel.engine.server.master.cleanup.PendingPipelineCleanup;
import org.apache.seatunnel.engine.server.master.cleanup.PipelineCleanupRecord;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.store.CheckpointControlStore;
import org.apache.seatunnel.engine.store.ConnectorJarRefCountStore;
import org.apache.seatunnel.engine.store.JobInfoStateStore;
import org.apache.seatunnel.engine.store.JobStateStore;
import org.apache.seatunnel.engine.store.LocalStoreStatistics;
import org.apache.seatunnel.engine.store.SlotProfileStateStore;
import org.apache.seatunnel.engine.store.StateTimestampStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastStoreDiagnostics;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastStoreFactory;

import com.hazelcast.spi.impl.NodeEngine;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.CHECKPOINT_MONITOR;

/**
 * {@link EngineStateStores} implementation backed by Hazelcast.
 *
 * <p>Engine code is not expected to reference this implementation directly. It is intended to be
 * created only during bootstrap and injected through interfaces.
 */
public class HazelcastEngineStateStores implements EngineStateStores {

    public static final String IDENTIFIER = HazelcastStoreFactory.IDENTIFIER;

    private static final List<String> LOCAL_STATISTICS_NAMES =
            List.of(
                    EngineStateStoreNames.RUNNING_JOB_INFO,
                    EngineStateStoreNames.RUNNING_JOB_STATE,
                    EngineStateStoreNames.STATE_TIMESTAMPS,
                    EngineStateStoreNames.OWNED_SLOT_PROFILES,
                    EngineStateStoreNames.RUNNING_JOB_METRICS,
                    EngineStateStoreNames.FINISHED_JOB_STATE,
                    EngineStateStoreNames.FINISHED_JOB_METRICS,
                    EngineStateStoreNames.FINISHED_JOB_VERTEX_INFO,
                    EngineStateStoreNames.CHECKPOINT_MONITOR,
                    EngineStateStoreNames.CONNECTOR_JAR_REF_COUNTERS,
                    EngineStateStoreNames.CHECKPOINT_ID,
                    EngineStateStoreNames.ERROR_HANDLER_COUNTER,
                    EngineStateStoreNames.PENDING_PIPELINE_CLEANUP);

    private final NodeEngine nodeEngine;
    private final HazelcastStoreFactory stores;
    private final int metricsPartitionCount;
    private final MetricsSnapshotStateStore coordinatorTaskMetrics;
    private final Supplier<CheckpointOverviewStateStore> coordinatorOverview;
    private final Supplier<JobStateStore> jobStateStore;
    private final Supplier<StateTimestampStateStore> stateTimestampStateStore;
    private final Supplier<JobInfoStateStore<JobRegistration>> jobInfoStateStore;
    private final Supplier<
                    SlotProfileStateStore<PipelineLocation, TaskGroupLocation, SlotAllocation>>
            slotProfileStateStore;
    private final Supplier<ConnectorJarRefCountStore<ConnectorJarIdentifier>>
            connectorJarRefCountStore;
    private volatile AuthoritativeStateStores<PendingJobCleanup, PendingPipelineCleanup>
            authoritativeStateStores;
    private volatile AuxiliaryStateStores auxiliaryStateStores;

    public HazelcastEngineStateStores(NodeEngine nodeEngine, int metricsPartitionCount) {
        this(nodeEngine, metricsPartitionCount, null);
    }

    public HazelcastEngineStateStores(
            NodeEngine nodeEngine,
            int metricsPartitionCount,
            Supplier<CheckpointOverviewStateStore> coordinatorOverview) {
        this(nodeEngine, metricsPartitionCount, coordinatorOverview, null);
    }

    public HazelcastEngineStateStores(
            NodeEngine nodeEngine,
            int metricsPartitionCount,
            Supplier<CheckpointOverviewStateStore> coordinatorOverview,
            MetricsSnapshotStateStore coordinatorTaskMetrics) {
        this.coordinatorTaskMetrics = coordinatorTaskMetrics;
        this.coordinatorOverview = coordinatorOverview;
        Objects.requireNonNull(nodeEngine, "nodeEngine");
        this.nodeEngine = nodeEngine;
        this.stores = new HazelcastStoreFactory(nodeEngine::getHazelcastInstance);
        this.metricsPartitionCount = metricsPartitionCount;
        this.jobStateStore = Suppliers.memoize(stores::jobStates);
        this.stateTimestampStateStore = Suppliers.memoize(stores::timestamps);
        this.jobInfoStateStore = Suppliers.memoize(stores::jobInfo);
        this.slotProfileStateStore =
                Suppliers.memoize(() -> stores.slots(HazelcastEngineStateStores::wireSlots));
        this.connectorJarRefCountStore =
                Suppliers.memoize(
                        () -> stores.jarReferences(RefCount::getReferences, RefCount::new));
    }

    public static Map<TaskGroupLocation, SlotAllocation> wireSlots(
            Map<TaskGroupLocation, SlotAllocation> allocations) {
        Map<TaskGroupLocation, SlotAllocation> wire = new HashMap<>(allocations.size());
        allocations.forEach((task, allocation) -> wire.put(task, SlotProfile.forWire(allocation)));
        return wire;
    }

    private void ensureInitialized() {
        if (authoritativeStateStores != null && auxiliaryStateStores != null) {
            return;
        }
        synchronized (this) {
            if (authoritativeStateStores != null && auxiliaryStateStores != null) {
                return;
            }

            MetricsSnapshotStateStore metricsSnapshotStore =
                    coordinatorTaskMetrics != null
                            ? coordinatorTaskMetrics
                            : new HazelcastMetricsSnapshotStateStore(
                                    nodeEngine.getHazelcastInstance(), metricsPartitionCount);
            CounterStateStore<String> checkpointCounterStore =
                    stores.counter(EngineStateStoreNames.CHECKPOINT_ID);
            CounterStateStore<String> errorHandlerCounterStore =
                    stores.counter(EngineStateStoreNames.ERROR_HANDLER_COUNTER);
            CheckpointOverviewStateStore ownedOverview =
                    coordinatorOverview == null ? stores.checkpointOverview() : null;
            this.authoritativeStateStores =
                    new DefaultAuthoritativeStateStores(
                            checkpointCounterStore,
                            errorHandlerCounterStore,
                            new CleanupRecordStore<>(
                                    stores.cleanup(EngineStateStoreNames.PENDING_JOB_CLEANUP),
                                    JobCleanupRecord::fromPending,
                                    JobCleanupRecord::toPending),
                            new CleanupRecordStore<>(
                                    stores.cleanup(EngineStateStoreNames.PENDING_PIPELINE_CLEANUP),
                                    PipelineCleanupRecord::fromPending,
                                    PipelineCleanupRecord::toPending));
            this.auxiliaryStateStores =
                    new DefaultAuxiliaryStateStores(
                            metricsSnapshotStore,
                            coordinatorOverview == null ? () -> ownedOverview : coordinatorOverview,
                            ownedOverview,
                            stores.finishedStates(JobStatusCountAggregator::new),
                            stores.finishedData(EngineStateStoreNames.FINISHED_JOB_METRICS),
                            stores.finishedData(EngineStateStoreNames.FINISHED_JOB_VERTEX_INFO));
        }
    }

    @Override
    public String backendIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public CheckpointControlStore<TaskLocation, TaskGroupLocation> checkpointControlStore(
            long jobId, int pipelineId) {
        return stores.checkpoint(jobId, pipelineId, WireTaskLocation::of);
    }

    @Override
    public List<String> localStatisticsNames() {
        return LOCAL_STATISTICS_NAMES;
    }

    @Override
    public Optional<LocalStoreStatistics> localStatistics(String storeName) {
        if (EngineStateStoreNames.RUNNING_JOB_METRICS.equals(storeName)
                && coordinatorTaskMetrics != null) {
            return coordinatorTaskMetrics.localStatistics();
        }
        if (CHECKPOINT_MONITOR.equals(storeName) && coordinatorOverview != null) {
            CheckpointOverviewStateStore current = coordinatorOverview.get();
            return current == null ? Optional.empty() : current.localStatistics();
        }
        return HazelcastStoreDiagnostics.read(nodeEngine.getHazelcastInstance(), storeName);
    }

    @Override
    public AuthoritativeStateStores<PendingJobCleanup, PendingPipelineCleanup> authoritative() {
        ensureInitialized();
        return authoritativeStateStores;
    }

    @Override
    public AuxiliaryStateStores auxiliary() {
        ensureInitialized();
        return auxiliaryStateStores;
    }

    @Override
    public JobStateStore jobStateStore() {
        return jobStateStore.get();
    }

    @Override
    public StateTimestampStateStore stateTimestampStateStore() {
        return stateTimestampStateStore.get();
    }

    @Override
    public JobInfoStateStore<JobRegistration> jobInfoStateStore() {
        return jobInfoStateStore.get();
    }

    @Override
    public SlotProfileStateStore<PipelineLocation, TaskGroupLocation, SlotAllocation>
            slotProfileStateStore() {
        return slotProfileStateStore.get();
    }

    @Override
    public ConnectorJarRefCountStore<ConnectorJarIdentifier> connectorJarRefCountStore() {
        return connectorJarRefCountStore.get();
    }

    @Override
    public void close() {
        if (auxiliaryStateStores != null) {
            auxiliaryStateStores.close();
        }
        if (authoritativeStateStores != null) {
            authoritativeStateStores.close();
        }
    }
}
