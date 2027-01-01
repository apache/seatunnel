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

package org.apache.seatunnel.translation.flink.source;

import org.apache.seatunnel.shade.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.seatunnel.shade.com.typesafe.config.Config;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.SupportSchemaEvolution;
import org.apache.seatunnel.api.source.event.ReaderCloseEvent;
import org.apache.seatunnel.api.source.event.ReaderOpenEvent;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.translation.flink.metric.FlinkMetricContext;

import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.core.io.InputStatus;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * The implementation of {@link SourceReader}, used for proxy all {@link
 * org.apache.seatunnel.api.source.SourceReader} in flink.
 *
 * @param <SplitT>
 */
public class FlinkSourceReader<SplitT extends SourceSplit>
        implements SourceReader<SeaTunnelRow, SplitWrapper<SplitT>> {

    public static final String SOURCE_FLOW_CONTROL_CONFIG = "schema-changes.source-flow-control";
    public static final String METRIC_PENDING_CHECKPOINTS = "schemaEvolutionPendingCheckpoints";
    private static final String SOURCE_KEEP_ALIVE_CONFIG = "schema-changes.source-keep-alive";
    private static final int CHECKPOINTS_PER_SCHEMA_CHANGE = 2;

    private final Logger LOGGER = LoggerFactory.getLogger(FlinkSourceReader.class);

    private final org.apache.seatunnel.api.source.SourceReader<SeaTunnelRow, SplitT> sourceReader;

    private final org.apache.seatunnel.api.source.SourceReader.Context context;

    private final FlinkRowCollector flinkRowCollector;

    private volatile CompletableFuture<Void> availabilityFuture;

    private static final long DEFAULT_WAIT_TIME_MILLIS = 1000L;

    private final ScheduledExecutorService scheduledExecutor;

    private final boolean sourceKeepAliveEnabled;

    private final boolean schemaFlowControlEnabled;
    private volatile int pendingSchemaCheckpoints;
    private long schemaSnapshotId = -1L;
    private long lastSchemaCheckpointId = -1L;

    private volatile ReaderLifecycle readerLifecycle = ReaderLifecycle.ACTIVE;

    public FlinkSourceReader(
            org.apache.seatunnel.api.source.SourceReader<SeaTunnelRow, SplitT> sourceReader,
            org.apache.seatunnel.api.source.SourceReader.Context context,
            Config envConfig) {
        this(sourceReader, context, envConfig, null);
    }

    public FlinkSourceReader(
            org.apache.seatunnel.api.source.SourceReader<SeaTunnelRow, SplitT> sourceReader,
            org.apache.seatunnel.api.source.SourceReader.Context context,
            Config envConfig,
            SupportSchemaEvolution schemaEvolutionSource) {
        this.scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor(
                        new ThreadFactoryBuilder()
                                .setDaemon(true)
                                .setNameFormat(
                                        String.format(
                                                "source-reader-scheduler-%d",
                                                context.getIndexOfSubtask()))
                                .build());
        this.sourceReader = sourceReader;
        this.context = context;
        MetricsContext metricsContext = context.getMetricsContext();
        this.flinkRowCollector =
                new FlinkRowCollector(envConfig, metricsContext, schemaEvolutionSource);
        this.schemaFlowControlEnabled =
                envConfig.hasPath(SOURCE_FLOW_CONTROL_CONFIG)
                        && envConfig.getBoolean(SOURCE_FLOW_CONTROL_CONFIG);
        this.sourceKeepAliveEnabled =
                envConfig.hasPath(SOURCE_KEEP_ALIVE_CONFIG)
                        && envConfig.getBoolean(SOURCE_KEEP_ALIVE_CONFIG);
        if (schemaFlowControlEnabled && metricsContext instanceof FlinkMetricContext) {
            ((FlinkMetricContext) metricsContext)
                    .gauge(METRIC_PENDING_CHECKPOINTS, () -> pendingSchemaCheckpoints);
        }
    }

    @Override
    public void start() {
        try {
            sourceReader.open();
            context.getEventListener().onEvent(new ReaderOpenEvent());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public InputStatus pollNext(ReaderOutput<SeaTunnelRow> output) throws Exception {
        if (readerLifecycle == ReaderLifecycle.FINISHED) {
            return InputStatus.END_OF_INPUT;
        }
        if (readerLifecycle == ReaderLifecycle.LOGICALLY_CLOSED
                || ((FlinkSourceReaderContext) context).isSendNoMoreElementEvent()) {
            suspendUntilReactivated();
            return InputStatus.NOTHING_AVAILABLE;
        }

        if (pendingSchemaCheckpoints > 0) {
            suspendUntilReactivated();
            return InputStatus.NOTHING_AVAILABLE;
        }

        sourceReader.pollNext(flinkRowCollector.withReaderOutput(output));
        int maxSameTableSchemaChanges = flinkRowCollector.maxSameTableSchemaChangesThisPollNext();
        if (schemaFlowControlEnabled && maxSameTableSchemaChanges > 0) {
            pendingSchemaCheckpoints = CHECKPOINTS_PER_SCHEMA_CHANGE * maxSameTableSchemaChanges;
            schemaSnapshotId = -1L;
            lastSchemaCheckpointId = -1L;
            suspendUntilReactivated();
            return InputStatus.NOTHING_AVAILABLE;
        }
        if (flinkRowCollector.isEmptyThisPollNext()) {
            waitForNextPoll();
            return InputStatus.NOTHING_AVAILABLE;
        }
        return InputStatus.MORE_AVAILABLE;
    }

    @Override
    public List<SplitWrapper<SplitT>> snapshotState(long checkpointId) {
        try {
            List<SplitT> splitTS = sourceReader.snapshotState(checkpointId);
            int pausedCheckpoints = pendingSchemaCheckpoints;
            if (pausedCheckpoints > 0 && schemaSnapshotId < 0) {
                schemaSnapshotId = checkpointId;
            }
            return splitTS.stream()
                    .map(split -> new SplitWrapper<>(split, pausedCheckpoints))
                    .collect(Collectors.toList());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        CompletableFuture<Void> future = availabilityFuture;
        return future != null ? future : CompletableFuture.completedFuture(null);
    }

    @Override
    public void addSplits(List<SplitWrapper<SplitT>> splits) {
        if (schemaFlowControlEnabled) {
            int restoredPending = 0;
            for (SplitWrapper<SplitT> split : splits) {
                if (split.getPendingSchemaCheckpoints() > restoredPending) {
                    restoredPending = split.getPendingSchemaCheckpoints();
                }
            }
            if (restoredPending > 0) {
                int rearmedCheckpoints =
                        ((restoredPending + CHECKPOINTS_PER_SCHEMA_CHANGE - 1)
                                        / CHECKPOINTS_PER_SCHEMA_CHANGE)
                                * CHECKPOINTS_PER_SCHEMA_CHANGE;
                pendingSchemaCheckpoints = Math.max(pendingSchemaCheckpoints, rearmedCheckpoints);
                schemaSnapshotId = -1L;
                lastSchemaCheckpointId = -1L;
            }
        }
        if (!splits.isEmpty() && context instanceof FlinkSourceReaderContext) {
            FlinkSourceReaderContext flinkContext = (FlinkSourceReaderContext) context;
            if (sourceKeepAliveEnabled
                    && (readerLifecycle == ReaderLifecycle.LOGICALLY_CLOSED
                            || flinkContext.isSendNoMoreElementEvent())) {
                flinkContext.resetNoMoreElementEvent();
                readerLifecycle = ReaderLifecycle.ACTIVE;
                completeAvailabilityFuture();
                LOGGER.info(
                        "Logically closed source reader [{}] reactivated for new splits",
                        context.getIndexOfSubtask());
            }
        }
        sourceReader.addSplits(
                splits.stream().map(SplitWrapper::getSourceSplit).collect(Collectors.toList()));
    }

    @Override
    public void notifyNoMoreSplits() {
        sourceReader.handleNoMoreSplits();
    }

    @Override
    public void handleSourceEvents(SourceEvent sourceEvent) {
        if (sourceEvent instanceof NoMoreElementEvent) {
            FlinkSourceReaderContext flinkContext = (FlinkSourceReaderContext) context;
            if (!flinkContext.isSendNoMoreElementEvent()) {
                LOGGER.debug(
                        "Ignore stale no-more-element acknowledgement for reactivated source "
                                + "reader [{}]",
                        context.getIndexOfSubtask());
            } else if (sourceKeepAliveEnabled) {
                readerLifecycle = ReaderLifecycle.LOGICALLY_CLOSED;
                LOGGER.info(
                        "Source reader [{}] logically closed; connector polling is suspended while "
                                + "the Flink task remains available for checkpoints",
                        context.getIndexOfSubtask());
            } else {
                readerLifecycle = ReaderLifecycle.FINISHED;
                completeAvailabilityFuture();
            }
        }
        if (sourceEvent instanceof SourceEventWrapper) {
            sourceReader.handleSourceEvent((((SourceEventWrapper) sourceEvent).getSourceEvent()));
        }
    }

    @Override
    public void close() throws Exception {
        completeAvailabilityFuture();
        sourceReader.close();
        context.getEventListener().onEvent(new ReaderCloseEvent());
        scheduledExecutor.shutdown();
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        sourceReader.notifyCheckpointComplete(checkpointId);
        if (pendingSchemaCheckpoints > 0
                && schemaSnapshotId >= 0
                && checkpointId >= schemaSnapshotId
                && checkpointId > lastSchemaCheckpointId) {
            lastSchemaCheckpointId = checkpointId;
            pendingSchemaCheckpoints--;
            if (pendingSchemaCheckpoints == 0) {
                completeAvailabilityFuture();
            } else if (pendingSchemaCheckpoints % CHECKPOINTS_PER_SCHEMA_CHANGE == 0) {
                schemaSnapshotId = -1L;
            }
        }
    }

    @Override
    public void notifyCheckpointAborted(long checkpointId) throws Exception {
        sourceReader.notifyCheckpointAborted(checkpointId);
    }

    private void scheduleComplete(CompletableFuture<Void> future) {
        scheduledExecutor.schedule(
                () -> future.complete(null), DEFAULT_WAIT_TIME_MILLIS, TimeUnit.MILLISECONDS);
    }

    private synchronized void waitForNextPoll() {
        if (availabilityFuture == null || availabilityFuture.isDone()) {
            availabilityFuture = new CompletableFuture<>();
            scheduleComplete(availabilityFuture);
            LOGGER.debug("No data available, wait for next poll.");
        }
    }

    /**
     * Suspends connector polling without finishing the Flink source task.
     *
     * <p>The underlying reader has already drained its assigned splits before it sends {@link
     * NoMoreElementEvent}; common source readers also stop their finished split fetchers at that
     * point. The task must nevertheless remain running on Flink 1.13 so that it can participate in
     * checkpoints. This incomplete future keeps the task dormant until a racing split assignment
     * explicitly reactivates it.
     */
    private synchronized void suspendUntilReactivated() {
        if (availabilityFuture == null || availabilityFuture.isDone()) {
            availabilityFuture = new CompletableFuture<>();
        }
    }

    private synchronized void completeAvailabilityFuture() {
        if (availabilityFuture != null && !availabilityFuture.isDone()) {
            availabilityFuture.complete(null);
        }
    }

    private enum ReaderLifecycle {
        ACTIVE,
        LOGICALLY_CLOSED,
        FINISHED
    }
}
