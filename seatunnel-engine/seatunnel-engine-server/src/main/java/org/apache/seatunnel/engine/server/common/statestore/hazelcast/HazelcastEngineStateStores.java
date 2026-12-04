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

import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames;

import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.job.RefCount;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.store.JobStateStore;
import org.apache.seatunnel.engine.store.StateTimestampStateStore;
import org.apache.seatunnel.engine.store.JobInfoStateStore;
import org.apache.seatunnel.engine.store.SlotProfileStateStore;
import org.apache.seatunnel.engine.store.ConnectorJarRefCountStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastJobStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastStateTimestampStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastJobInfoStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastSlotProfileStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastConnectorJarRefCountStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastCleanupStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastFinishedJobStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastFinishedJobStore;
import org.apache.seatunnel.engine.server.master.JobStatusCountAggregator;

import org.apache.seatunnel.engine.server.common.statestore.AuthoritativeStateStores;
import org.apache.seatunnel.engine.server.common.statestore.AuxiliaryStateStores;
import org.apache.seatunnel.engine.server.common.statestore.DefaultAuthoritativeStateStores;
import org.apache.seatunnel.engine.server.common.statestore.DefaultAuxiliaryStateStores;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.hazelcast.HazelcastCheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.common.statestore.counter.hazelcast.HazelcastCounterStateStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.hazelcast.HazelcastMetricsSnapshotStateStore;

import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.store.CheckpointControlStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastCheckpointControlStore;

import com.hazelcast.spi.impl.NodeEngine;

import org.apache.seatunnel.engine.store.LocalStoreStatistics;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastStoreDiagnostics;

import org.apache.seatunnel.shade.com.google.common.base.Suppliers;

import java.util.Optional;
import java.util.Objects;
import java.util.function.Supplier;

import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.RUNNING_JOB_STATE;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.CHECKPOINT_ID;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.CHECKPOINT_MONITOR;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.ERROR_HANDLER_COUNTER;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.RUNNING_JOB_METRICS;

/**
 * {@link EngineStateStores} implementation backed by Hazelcast.
 *
 * <p>Engine code is not expected to reference this implementation directly. It is intended to be
 * created only during bootstrap and injected through interfaces.
 */
public class HazelcastEngineStateStores implements EngineStateStores {

    private final NodeEngine nodeEngine;
    private final int metricsPartitionCount;
    private final Supplier<CheckpointOverviewStateStore> coordinatorOverview;
    private final Supplier<JobStateStore> jobStateStore;
    private final Supplier<StateTimestampStateStore> stateTimestampStateStore;
    private final Supplier<JobInfoStateStore<JobInfo>> jobInfoStateStore;
    private final Supplier<SlotProfileStateStore<PipelineLocation, TaskGroupLocation, SlotProfile>> slotProfileStateStore;
    private final Supplier<ConnectorJarRefCountStore<ConnectorJarIdentifier, RefCount>> connectorJarRefCountStore;
    private volatile AuthoritativeStateStores authoritativeStateStores;
    private volatile AuxiliaryStateStores auxiliaryStateStores;

    public HazelcastEngineStateStores(NodeEngine nodeEngine, int metricsPartitionCount) {
        this(nodeEngine, metricsPartitionCount, null);
    }

    public HazelcastEngineStateStores(NodeEngine nodeEngine, int metricsPartitionCount,
            Supplier<CheckpointOverviewStateStore> coordinatorOverview) {
        this.coordinatorOverview = coordinatorOverview;
        Objects.requireNonNull(nodeEngine, "nodeEngine");
        this.nodeEngine = nodeEngine;
        this.metricsPartitionCount = metricsPartitionCount;
        this.jobStateStore = Suppliers.memoize(() -> new HazelcastJobStateStore(nodeEngine.getHazelcastInstance().getMap(EngineStateStoreNames.RUNNING_JOB_STATE)));
        this.stateTimestampStateStore = Suppliers.memoize(() -> new HazelcastStateTimestampStateStore(nodeEngine.getHazelcastInstance().getMap(EngineStateStoreNames.STATE_TIMESTAMPS)));
        this.jobInfoStateStore = Suppliers.memoize(() -> new HazelcastJobInfoStateStore<>(nodeEngine.getHazelcastInstance().getMap(EngineStateStoreNames.RUNNING_JOB_INFO)));
        this.slotProfileStateStore = Suppliers.memoize(() -> new HazelcastSlotProfileStateStore<>(nodeEngine.getHazelcastInstance().getMap(EngineStateStoreNames.OWNED_SLOT_PROFILES)));
        this.connectorJarRefCountStore = Suppliers.memoize(() -> new HazelcastConnectorJarRefCountStore<>(nodeEngine.getHazelcastInstance().getMap(EngineStateStoreNames.CONNECTOR_JAR_REF_COUNTERS)));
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
                    new HazelcastMetricsSnapshotStateStore(
                            nodeEngine.getHazelcastInstance().getMap(RUNNING_JOB_METRICS),
                            metricsPartitionCount);
            CounterStateStore<String> checkpointCounterStore =
                    new HazelcastCounterStateStore<>(
                            nodeEngine.getHazelcastInstance().getMap(CHECKPOINT_ID));
            CounterStateStore<String> errorHandlerCounterStore =
                    new HazelcastCounterStateStore<>(
                            nodeEngine.getHazelcastInstance().getMap(ERROR_HANDLER_COUNTER));
            CheckpointOverviewStateStore ownedOverview = coordinatorOverview == null
                    ? new HazelcastCheckpointOverviewStateStore(
                            nodeEngine.getHazelcastInstance().getMap(CHECKPOINT_MONITOR))
                    : null;
            this.authoritativeStateStores =
                    new DefaultAuthoritativeStateStores(
                            checkpointCounterStore,
                            errorHandlerCounterStore,
                            new HazelcastCleanupStateStore<>(
                                    nodeEngine.getHazelcastInstance().getMap(EngineStateStoreNames.PENDING_JOB_CLEANUP)),
                            new HazelcastCleanupStateStore<>(
                                    nodeEngine.getHazelcastInstance().getMap(EngineStateStoreNames.PENDING_PIPELINE_CLEANUP)));
            this.auxiliaryStateStores =
                    new DefaultAuxiliaryStateStores(
                            metricsSnapshotStore,
                            coordinatorOverview == null ? () -> ownedOverview : coordinatorOverview,
                            ownedOverview,
                            new HazelcastFinishedJobStateStore<>(
                                    nodeEngine.getHazelcastInstance().getMap(EngineStateStoreNames.FINISHED_JOB_STATE),
                                    JobStatusCountAggregator::new),
                            new HazelcastFinishedJobStore<>(
                                    nodeEngine.getHazelcastInstance().getMap(EngineStateStoreNames.FINISHED_JOB_METRICS)),
                            new HazelcastFinishedJobStore<>(
                                    nodeEngine.getHazelcastInstance().getMap(EngineStateStoreNames.FINISHED_JOB_VERTEX_INFO)));
        }
    }

    @Override
    public CheckpointControlStore<TaskLocation, TaskGroupLocation> checkpointControlStore(
            long jobId, int pipelineId) {
        return new HazelcastCheckpointControlStore<>(
                nodeEngine.getHazelcastInstance().getMap(RUNNING_JOB_STATE), jobId, pipelineId);
    }

    @Override
    public Optional<LocalStoreStatistics> localStatistics(String storeName) {
        if (CHECKPOINT_MONITOR.equals(storeName) && coordinatorOverview != null) {
            CheckpointOverviewStateStore current = coordinatorOverview.get();
            return current == null ? Optional.empty() : current.localStatistics();
        }
        return HazelcastStoreDiagnostics.read(nodeEngine.getHazelcastInstance(), storeName);
    }

    @Override
    public AuthoritativeStateStores authoritative() {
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
    public JobInfoStateStore<JobInfo> jobInfoStateStore() {
        return jobInfoStateStore.get();
    }

    @Override
    public SlotProfileStateStore<PipelineLocation, TaskGroupLocation, SlotProfile> slotProfileStateStore() {
        return slotProfileStateStore.get();
    }

    @Override
    public ConnectorJarRefCountStore<ConnectorJarIdentifier, RefCount> connectorJarRefCountStore() {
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
