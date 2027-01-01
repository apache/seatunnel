/*
 *  Licensed to the Apache Software Foundation (ASF) under one or more
 *  contributor license agreements.  See the NOTICE file distributed with
 *  this work for additional information regarding copyright ownership.
 *  The ASF licenses this file to You under the Apache License, Version 2.0
 *  (the "License"); you may not use this file except in compliance with
 *  the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.apache.seatunnel.translation.flink.sink;

import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.common.metrics.Meter;
import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.sink.DirtyDataAwareSinkWriter;
import org.apache.seatunnel.api.sink.DirtyRecordThresholdExceededException;
import org.apache.seatunnel.api.sink.MultiTableResourceManager;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.SupportResourceShare;
import org.apache.seatunnel.api.sink.SupportSchemaEvolutionSinkWriter;
import org.apache.seatunnel.api.sink.event.WriterCloseEvent;
import org.apache.seatunnel.api.table.schema.SchemaChangePolicy;
import org.apache.seatunnel.api.table.schema.SchemaChangeType;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.schema.exception.SchemaChangePolicyException;
import org.apache.seatunnel.api.table.schema.exception.SchemaEvolutionErrorCode;
import org.apache.seatunnel.api.table.schema.exception.SinkWriterSchemaException;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.apache.flink.api.connector.sink2.CommittingSinkWriter;
import org.apache.flink.api.connector.sink2.StatefulSinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.runtime.execution.SuppressRestartsException;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Slf4j
public class FlinkSinkWriter<CommT, WriterStateT>
        implements CommittingSinkWriter<SeaTunnelRow, CommitWrapper<CommT>>,
                StatefulSinkWriter<SeaTunnelRow, FlinkWriterState<WriterStateT>> {

    private final SinkWriter<SeaTunnelRow, CommT, WriterStateT> sinkWriter;
    private final SinkWriter.Context context;
    private final Counter sinkWriteCount;
    private final Counter sinkWriteBytes;
    private final Counter sinkDirtyRecordCount;
    private final Meter sinkWriterQPS;
    private long checkpointId;
    private MultiTableResourceManager resourceManager;
    private boolean closed = false;
    private boolean isMultiTableSink = false;
    private final List<SchemaChangeType> supportedSchemaChangeTypes;

    public FlinkSinkWriter(
            SinkWriter<SeaTunnelRow, CommT, WriterStateT> sinkWriter,
            WriterInitContext initContext,
            SinkWriter.Context context) {
        this(sinkWriter, initContext, context, 1, null);
    }

    public FlinkSinkWriter(
            SinkWriter<SeaTunnelRow, CommT, WriterStateT> sinkWriter,
            WriterInitContext initContext,
            SinkWriter.Context context,
            long checkpointId) {
        this(sinkWriter, initContext, context, checkpointId, null);
    }

    public FlinkSinkWriter(
            SinkWriter<SeaTunnelRow, CommT, WriterStateT> sinkWriter,
            WriterInitContext initContext,
            SinkWriter.Context context,
            long checkpointId,
            List<SchemaChangeType> supportedSchemaChangeTypes) {
        this.sinkWriter = sinkWriter;
        this.context = context;
        this.checkpointId =
                Math.max(checkpointId, initContext.getRestoredCheckpointId().orElse(0L) + 1);
        this.supportedSchemaChangeTypes = supportedSchemaChangeTypes;
        MetricsContext metricsContext = context.getMetricsContext();
        this.sinkWriteCount = metricsContext.counter(MetricNames.SINK_WRITE_COUNT);
        this.sinkWriteBytes = metricsContext.counter(MetricNames.SINK_WRITE_BYTES);
        this.sinkDirtyRecordCount =
                sinkWriter instanceof DirtyDataAwareSinkWriter
                        ? metricsContext.counter(MetricNames.SINK_DIRTY_RECORD_COUNT)
                        : null;
        this.sinkWriterQPS = metricsContext.meter(MetricNames.SINK_WRITE_QPS);

        if (sinkWriter instanceof SupportResourceShare) {
            resourceManager =
                    ((SupportResourceShare) sinkWriter).initMultiTableResourceManager(1, 1);
            ((SupportResourceShare) sinkWriter).setMultiTableResourceManager(resourceManager, 0);
            isMultiTableSink = true;
        }
    }

    @Override
    public void write(
            SeaTunnelRow element, org.apache.flink.api.connector.sink2.SinkWriter.Context context)
            throws IOException, InterruptedException {
        if (element == null) {
            return;
        }

        SeaTunnelRow seaTunnelRow = (SeaTunnelRow) element;
        Map<String, Object> options = seaTunnelRow.getOptionsOrNull();

        if (options != null && handleControlMessage(options)) {
            return;
        }

        try {
            if (sinkWriter instanceof DirtyDataAwareSinkWriter) {
                boolean accepted =
                        ((DirtyDataAwareSinkWriter<SeaTunnelRow, CommT, WriterStateT>) sinkWriter)
                                .writeAndReport(seaTunnelRow);
                if (!accepted) {
                    sinkDirtyRecordCount.inc();
                    return;
                }
            } else {
                sinkWriter.write(seaTunnelRow);
            }
        } catch (DirtyRecordThresholdExceededException e) {
            throw new SuppressRestartsException(e);
        }
        sinkWriteCount.inc();
        sinkWriteBytes.inc(seaTunnelRow.getBytesSize());
        sinkWriterQPS.markEvent();
    }

    private boolean handleControlMessage(Map<String, Object> options) throws IOException {
        if (options.containsKey("schema_change_ack")) {
            log.debug("FlinkSinkWriter received schema change ack - filtering out control message");
            return true;
        }

        if (options.containsKey("schema_change_event")) {
            handleSchemaChangeEvent((SchemaChangeEvent) options.get("schema_change_event"));
            return true;
        }

        return false;
    }

    private void handleSchemaChangeEvent(SchemaChangeEvent schemaChangeEvent) throws IOException {
        log.info(
                "FlinkSinkWriter applying SchemaChangeEvent for table: {}",
                schemaChangeEvent.tableIdentifier());

        try {
            if (supportedSchemaChangeTypes != null
                    && !SchemaChangePolicy.isSupported(
                            schemaChangeEvent, supportedSchemaChangeTypes)
                    && SchemaChangePolicy.isSafeToIgnore(schemaChangeEvent)) {
                log.warn(
                        "Drop unsupported comment-only schema change event {} for table {}.",
                        schemaChangeEvent.getEventType(),
                        schemaChangeEvent.tableIdentifier());
                return;
            }
            if (supportedSchemaChangeTypes != null) {
                SchemaChangePolicy.validateSupported(
                        schemaChangeEvent,
                        supportedSchemaChangeTypes,
                        schemaChangeEvent.getJobId());
            }
            if (sinkWriter instanceof SupportSchemaEvolutionSinkWriter) {
                ((SupportSchemaEvolutionSinkWriter) sinkWriter)
                        .applySchemaChange(schemaChangeEvent);
            } else if (SchemaChangePolicy.overridesDeprecatedSchemaChangeMethod(sinkWriter)) {
                log.warn(
                        "Sink writer {} still uses the deprecated SinkWriter.applySchemaChange "
                                + "method. Migrate it to SupportSchemaEvolutionSinkWriter.",
                        sinkWriter.getClass().getName());
                sinkWriter.applySchemaChange(schemaChangeEvent);
            } else {
                log.warn(
                        "Drop schema change event {} for table {} because sink writer {} inherits "
                                + "the deprecated no-op applySchemaChange method. This compatibility "
                                + "fallback will be removed in the next release; implement "
                                + "SupportSchemaEvolutionSinkWriter, disable schema-changes.enabled, "
                                + "or exclude this event type.",
                        schemaChangeEvent.getEventType(),
                        schemaChangeEvent.tableIdentifier(),
                        sinkWriter.getClass().getName());
                return;
            }
            log.info(
                    "FlinkSinkWriter successfully handled SchemaChangeEvent for table: {}",
                    schemaChangeEvent.tableIdentifier());
        } catch (SchemaChangePolicyException e) {
            // A deterministic capability rejection must not restart and replay the same DDL.
            throw new SuppressRestartsException(e);
        } catch (Exception e) {
            throw new SinkWriterSchemaException(
                    SchemaEvolutionErrorCode.SCHEMA_EVENT_PROCESSING_FAILED,
                    "Failed to apply schema change in Flink sink writer",
                    schemaChangeEvent.tableIdentifier(),
                    schemaChangeEvent.getJobId(),
                    e);
        }
    }

    @Override
    public void flush(boolean endOfInput) throws IOException, InterruptedException {
        if (closed) {
            return;
        }
    }

    @Override
    public Collection<CommitWrapper<CommT>> prepareCommit()
            throws IOException, InterruptedException {
        if (closed) {
            return new ArrayList<>();
        }

        try {
            Optional<CommT> commitInfo = sinkWriter.prepareCommit(this.checkpointId);

            List<CommitWrapper<CommT>> wrappedCommits = new ArrayList<>();
            if (commitInfo.isPresent()) {
                wrappedCommits.add(
                        new CheckpointCommitWrapper<>(commitInfo.get(), this.checkpointId));
            }
            return wrappedCommits;
        } catch (Exception e) {
            throw new IOException("Failed to prepare commit for sink writer", e);
        }
    }

    @Override
    public List<FlinkWriterState<WriterStateT>> snapshotState(long checkpointId)
            throws IOException {
        try {
            List<WriterStateT> states = sinkWriter.snapshotState(checkpointId);
            List<FlinkWriterState<WriterStateT>> wrappedStates = new ArrayList<>();
            if (states != null) {
                for (WriterStateT state : states) {
                    wrappedStates.add(new FlinkWriterState<>(checkpointId, state));
                }
            }

            log.debug(
                    "Snapshotted {} states for checkpointId: {}",
                    wrappedStates.size(),
                    checkpointId);

            // Update internal checkpoint ID for next checkpoint (similar to flink-common)
            // This is critical for maintaining transaction boundaries in schema evolution scenarios
            long previousCheckpointId = this.checkpointId;
            this.checkpointId = checkpointId + 1;

            log.debug(
                    "Updated internal checkpointId from {} to {} after snapshot",
                    previousCheckpointId,
                    this.checkpointId);

            return wrappedStates;
        } catch (Exception e) {
            log.error("Error during state snapshot for checkpointId: {}", checkpointId, e);
            throw new IOException("Failed to snapshot writer state", e);
        }
    }

    @Override
    public void close() throws Exception {
        if (closed) {
            return;
        }

        try {
            // Perform final flush before closing to ensure all data is committed
            log.debug("Performing final flush before closing sink writer");
            flush(true);
        } catch (Exception e) {
            log.warn("Error during final flush before close", e);
            // Continue with close even if flush fails
        }

        try {
            sinkWriter.close();
            context.getEventListener().onEvent(new WriterCloseEvent());
        } catch (Exception e) {
            log.error("Error closing sink writer: " + e.getMessage(), e);
        } finally {
            closed = true;
        }

        // Close resource manager
        try {
            if (resourceManager != null) {
                resourceManager.close();
            }
        } catch (Throwable e) {
            log.error("close resourceManager error", e);
        }
    }
}
