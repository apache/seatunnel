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

package org.apache.seatunnel.engine.store.rocksdb;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.server.common.statestore.AuthoritativeStateStores;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.store.CheckpointControlStore;
import org.apache.seatunnel.engine.store.CleanupStateStore;
import org.apache.seatunnel.engine.store.ConnectorJarRefCountStore;
import org.apache.seatunnel.engine.store.EngineStateStores;
import org.apache.seatunnel.engine.store.FinishedJobStateStore;
import org.apache.seatunnel.engine.store.FinishedJobStore;
import org.apache.seatunnel.engine.store.JobInfoStateStore;
import org.apache.seatunnel.engine.store.JobRegistration;
import org.apache.seatunnel.engine.store.JobStateStore;
import org.apache.seatunnel.engine.store.MemberStateStoreProvider;
import org.apache.seatunnel.engine.store.SlotProfileStateStore;
import org.apache.seatunnel.engine.store.StateTimestampStateStore;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Owns the complete table set and its expiry task for the lifetime of one member. */
final class RocksDbMemberStateStores<J, P, S, D>
        implements EngineStateStores<J, P, S, D>,
                AuthoritativeStateStores<J, P>,
                EngineStateStores.Auxiliary<S, D> {
    private static final Logger LOG = LoggerFactory.getLogger(RocksDbMemberStateStores.class);
    private final RocksDbControlDatabase database;
    private final RocksDbRuntimeState.Jobs jobs;
    private final RocksDbRuntimeState.Times times;
    private final RocksDbRuntimeState.Registrations registrations;
    private final RocksDbRuntimeState.Slots slots;
    private final RocksDbRuntimeState.Cleanup<Long, J> jobCleanup;
    private final RocksDbRuntimeState.Cleanup<PipelineLocation, P> pipelineCleanup;
    private final RocksDbRuntimeState.Counters checkpoints;
    private final RocksDbRuntimeState.Counters errors;
    private final RocksDbRuntimeState.References references;
    private final RocksDbHistory.Status<S> finishedStates;
    private final RocksDbHistory<JobMetrics> finishedMetrics;
    private final RocksDbHistory<D> graphs;
    private final RocksDbObservations.Overviews overviews;
    private final RocksDbObservations.Metrics metrics;
    private final ScheduledExecutorService expiry;

    RocksDbMemberStateStores(
            RocksDbControlDatabase db,
            MemberStateStoreProvider.Context<J, P, S, D> context,
            Clock clock) {
        database = db;
        jobs = new RocksDbRuntimeState.Jobs(db);
        times = new RocksDbRuntimeState.Times(db);
        registrations = new RocksDbRuntimeState.Registrations(db);
        slots = new RocksDbRuntimeState.Slots(db);
        jobCleanup =
                new RocksDbRuntimeState.Cleanup<>(
                        db, RocksDbFamily.JOB_CLEANUP, Long.class, context.getJobCleanupType());
        pipelineCleanup =
                new RocksDbRuntimeState.Cleanup<>(
                        db,
                        RocksDbFamily.PIPELINE_CLEANUP,
                        PipelineLocation.class,
                        context.getPipelineCleanupType());
        checkpoints = new RocksDbRuntimeState.Counters(db, RocksDbFamily.CHECKPOINT_COUNTERS);
        errors = new RocksDbRuntimeState.Counters(db, RocksDbFamily.ERROR_COUNTERS);
        references = new RocksDbRuntimeState.References(db);
        expiry =
                Executors.newSingleThreadScheduledExecutor(
                        task -> {
                            Thread thread = new Thread(task, "seatunnel-rocksdb-history-expiry");
                            thread.setDaemon(true);
                            return thread;
                        });
        finishedStates =
                new RocksDbHistory.Status<>(
                        db,
                        context.getFinishedJobStateType(),
                        clock,
                        expiry,
                        context.getJobId(),
                        context.getJobStatus());
        finishedMetrics =
                new RocksDbHistory<>(
                        db, RocksDbFamily.FINISHED_METRICS, JobMetrics.class, clock, expiry);
        graphs =
                new RocksDbHistory<>(
                        db,
                        RocksDbFamily.FINISHED_GRAPHS,
                        context.getFinishedJobGraphType(),
                        clock,
                        expiry);
        overviews = new RocksDbObservations.Overviews(db);
        metrics = new RocksDbObservations.Metrics(db);
        expiry.scheduleWithFixedDelay(
                () -> {
                    try {
                        if (context.getLocalCoordinator().getAsBoolean()) {
                            finishedStates.expireDue();
                            finishedMetrics.expireDue();
                            graphs.expireDue();
                        }
                    } catch (RuntimeException failure) {
                        LOG.warn("Cannot expire retained RocksDB job records", failure);
                    }
                },
                1,
                1,
                TimeUnit.SECONDS);
    }

    @Override
    public String backendIdentifier() {
        return RocksDbBackendOptions.IDENTIFIER;
    }

    @Override
    public AuthoritativeStateStores<J, P> authoritative() {
        return this;
    }

    @Override
    public EngineStateStores.Auxiliary<S, D> auxiliary() {
        return this;
    }

    @Override
    public CheckpointControlStore<TaskLocation, TaskGroupLocation> checkpointControlStore(
            long jobId, int pipelineId) {
        return new RocksDbRuntimeState.Checkpoints(jobs, jobId, pipelineId);
    }

    @Override
    public JobStateStore jobStateStore() {
        return jobs;
    }

    @Override
    public StateTimestampStateStore stateTimestampStateStore() {
        return times;
    }

    @Override
    public JobInfoStateStore<JobRegistration> jobInfoStateStore() {
        return registrations;
    }

    @Override
    public SlotProfileStateStore<PipelineLocation, TaskGroupLocation, SlotAllocation>
            slotProfileStateStore() {
        return slots;
    }

    @Override
    public ConnectorJarRefCountStore<ConnectorJarIdentifier> connectorJarRefCountStore() {
        return references;
    }

    @Override
    public CounterStateStore<String> checkpointCounterStore() {
        return checkpoints;
    }

    @Override
    public CounterStateStore<String> errorHandlerCounterStore() {
        return errors;
    }

    @Override
    public CleanupStateStore<Long, J> jobCleanupStateStore() {
        return jobCleanup;
    }

    @Override
    public CleanupStateStore<PipelineLocation, P> pipelineCleanupStateStore() {
        return pipelineCleanup;
    }

    @Override
    public FinishedJobStateStore<S, JobStatus> finishedJobStateStore() {
        return finishedStates;
    }

    @Override
    public FinishedJobStore<JobMetrics> finishedJobMetricsStore() {
        return finishedMetrics;
    }

    @Override
    public FinishedJobStore<D> finishedJobDAGInfoStore() {
        return graphs;
    }

    @Override
    public CheckpointOverviewStateStore checkpointOverviewStateStore() {
        return overviews;
    }

    @Override
    public MetricsSnapshotStateStore metricsSnapshotStore() {
        return metrics;
    }

    @Override
    public void close() {
        synchronized (database) {
            database.close();
            expiry.shutdownNow();
        }
    }
}
