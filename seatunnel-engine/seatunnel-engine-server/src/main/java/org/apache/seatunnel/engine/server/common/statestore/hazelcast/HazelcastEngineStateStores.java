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

import org.apache.seatunnel.engine.server.common.statestore.AuthoritativeStateStores;
import org.apache.seatunnel.engine.server.common.statestore.AuxiliaryStateStores;
import org.apache.seatunnel.engine.server.common.statestore.DefaultAuthoritativeStateStores;
import org.apache.seatunnel.engine.server.common.statestore.DefaultAuxiliaryStateStores;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.hazelcast.HazelcastCheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.cleanup.CleanupStateStore;
import org.apache.seatunnel.engine.server.common.statestore.cleanup.hazelcast.HazelcastCleanupStateStore;
import org.apache.seatunnel.engine.server.common.statestore.connectorjar.ConnectorJarRefCountStore;
import org.apache.seatunnel.engine.server.common.statestore.connectorjar.hazelcast.HazelcastConnectorJarRefCountStore;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.common.statestore.counter.hazelcast.HazelcastCounterStateStore;
import org.apache.seatunnel.engine.server.common.statestore.finished.FinishedJobDAGInfoStore;
import org.apache.seatunnel.engine.server.common.statestore.finished.FinishedJobMetricsStore;
import org.apache.seatunnel.engine.server.common.statestore.finished.FinishedJobStateStore;
import org.apache.seatunnel.engine.server.common.statestore.finished.hazelcast.HazelcastFinishedJobDAGInfoStore;
import org.apache.seatunnel.engine.server.common.statestore.finished.hazelcast.HazelcastFinishedJobMetricsStore;
import org.apache.seatunnel.engine.server.common.statestore.finished.hazelcast.HazelcastFinishedJobStateStore;
import org.apache.seatunnel.engine.server.common.statestore.jobinfo.JobInfoStateStore;
import org.apache.seatunnel.engine.server.common.statestore.jobinfo.hazelcast.HazelcastJobInfoStateStore;
import org.apache.seatunnel.engine.server.common.statestore.jobstate.JobStateStore;
import org.apache.seatunnel.engine.server.common.statestore.jobstate.hazelcast.HazelcastJobStateStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.hazelcast.HazelcastMetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.common.statestore.slot.SlotProfileStateStore;
import org.apache.seatunnel.engine.server.common.statestore.slot.hazelcast.HazelcastSlotProfileStateStore;
import org.apache.seatunnel.engine.server.common.statestore.timestamp.StateTimestampStateStore;
import org.apache.seatunnel.engine.server.common.statestore.timestamp.hazelcast.HazelcastStateTimestampStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.master.cleanup.JobCleanupRecord;
import org.apache.seatunnel.engine.server.master.cleanup.PipelineCleanupRecord;

import com.hazelcast.spi.impl.NodeEngine;

import java.util.Objects;

import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.CHECKPOINT_ID;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.CHECKPOINT_MONITOR;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.CONNECTOR_JAR_REF_COUNTERS;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.ERROR_HANDLER_COUNTER;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.FINISHED_JOB_METRICS;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.FINISHED_JOB_STATE;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.FINISHED_JOB_VERTEX_INFO;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.OWNED_SLOT_PROFILES;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.PENDING_JOB_CLEANUP;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.PENDING_PIPELINE_CLEANUP;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.RUNNING_JOB_INFO;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.RUNNING_JOB_METRICS;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.RUNNING_JOB_STATE;
import static org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames.STATE_TIMESTAMPS;

/**
 * {@link EngineStateStores} implementation backed by Hazelcast.
 *
 * <p>Engine code is not expected to reference this implementation directly. It is intended to be
 * created only during bootstrap and injected through interfaces.
 */
public class HazelcastEngineStateStores implements EngineStateStores {

    private final NodeEngine nodeEngine;
    private final int metricsPartitionCount;
    private volatile AuthoritativeStateStores authoritativeStateStores;
    private volatile AuxiliaryStateStores auxiliaryStateStores;

    public HazelcastEngineStateStores(NodeEngine nodeEngine, int metricsPartitionCount) {
        Objects.requireNonNull(nodeEngine, "nodeEngine");
        this.nodeEngine = nodeEngine;
        this.metricsPartitionCount = metricsPartitionCount;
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
            CheckpointOverviewStateStore checkpointOverviewStateStore =
                    new HazelcastCheckpointOverviewStateStore(
                            nodeEngine.getHazelcastInstance().getMap(CHECKPOINT_MONITOR));
            StateTimestampStateStore stateTimestampStateStore =
                    new HazelcastStateTimestampStateStore(
                            nodeEngine.getHazelcastInstance().getMap(STATE_TIMESTAMPS));
            CleanupStateStore<Long, JobCleanupRecord> jobCleanupStateStore =
                    new HazelcastCleanupStateStore<>(
                            nodeEngine.getHazelcastInstance().getMap(PENDING_JOB_CLEANUP));
            CleanupStateStore<PipelineLocation, PipelineCleanupRecord> pipelineCleanupStateStore =
                    new HazelcastCleanupStateStore<>(
                            nodeEngine.getHazelcastInstance().getMap(PENDING_PIPELINE_CLEANUP));
            JobStateStore jobStateStore =
                    new HazelcastJobStateStore(
                            nodeEngine.getHazelcastInstance().getMap(RUNNING_JOB_STATE));
            ConnectorJarRefCountStore connectorJarRefCountStore =
                    new HazelcastConnectorJarRefCountStore(
                            nodeEngine.getHazelcastInstance().getMap(CONNECTOR_JAR_REF_COUNTERS));
            JobInfoStateStore jobInfoStateStore =
                    new HazelcastJobInfoStateStore(
                            nodeEngine.getHazelcastInstance().getMap(RUNNING_JOB_INFO));
            SlotProfileStateStore slotProfileStateStore =
                    new HazelcastSlotProfileStateStore(
                            nodeEngine.getHazelcastInstance().getMap(OWNED_SLOT_PROFILES));
            FinishedJobStateStore finishedJobStateStore =
                    new HazelcastFinishedJobStateStore(
                            nodeEngine.getHazelcastInstance().getMap(FINISHED_JOB_STATE));
            FinishedJobMetricsStore finishedJobMetricsStore =
                    new HazelcastFinishedJobMetricsStore(
                            nodeEngine.getHazelcastInstance().getMap(FINISHED_JOB_METRICS));
            FinishedJobDAGInfoStore finishedJobDAGInfoStore =
                    new HazelcastFinishedJobDAGInfoStore(
                            nodeEngine.getHazelcastInstance().getMap(FINISHED_JOB_VERTEX_INFO));
            this.authoritativeStateStores =
                    new DefaultAuthoritativeStateStores(
                            checkpointCounterStore,
                            errorHandlerCounterStore,
                            jobCleanupStateStore,
                            pipelineCleanupStateStore,
                            jobStateStore,
                            jobInfoStateStore,
                            slotProfileStateStore);
            this.auxiliaryStateStores =
                    new DefaultAuxiliaryStateStores(
                            metricsSnapshotStore,
                            checkpointOverviewStateStore,
                            stateTimestampStateStore,
                            finishedJobStateStore,
                            finishedJobMetricsStore,
                            finishedJobDAGInfoStore,
                            connectorJarRefCountStore);
        }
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
    public void close() {
        if (auxiliaryStateStores != null) {
            auxiliaryStateStores.close();
        }
        if (authoritativeStateStores != null) {
            authoritativeStateStores.close();
        }
    }
}
