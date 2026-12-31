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

package org.apache.seatunnel.translation.flink.sink;

import org.apache.seatunnel.api.sink.DirtyDataAwareSinkWriter;
import org.apache.seatunnel.api.sink.DirtyRecordCollector;
import org.apache.seatunnel.api.sink.NoOpDirtyRecordCollector;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SupportSchemaEvolutionSink;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableSink;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.schema.SchemaChangeType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.utils.SerializationUtils;
import org.apache.seatunnel.translation.flink.serialization.CommitWrapperSerializer;
import org.apache.seatunnel.translation.flink.serialization.FlinkSimpleVersionedSerializer;
import org.apache.seatunnel.translation.flink.serialization.FlinkWriterStateSerializer;

import org.apache.flink.api.connector.sink.Committer;
import org.apache.flink.api.connector.sink.GlobalCommitter;
import org.apache.flink.api.connector.sink.Sink;
import org.apache.flink.api.connector.sink.SinkWriter;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.sql.DriverManager;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * The sink implementation of {@link Sink}, the entrypoint of flink sink translation
 *
 * @param <InputT> The generic type of input data
 * @param <CommT> The generic type of commit message
 * @param <WriterStateT> The generic type of writer state
 * @param <GlobalCommT> The generic type of global commit message
 */
@Slf4j
public class FlinkSink<InputT, CommT, WriterStateT, GlobalCommT>
        implements Sink<InputT, CommitWrapper<CommT>, FlinkWriterState<WriterStateT>, GlobalCommT> {

    static {
        // Load DriverManager first to avoid deadlock between DriverManager's
        // static initialization block and specific driver class's static
        // initialization block when two different driver classes are loading
        // concurrently using Class.forName while DriverManager is uninitialized
        // before.
        //
        // This could happen in JDK 8 but not above as driver loading has been
        // moved out of DriverManager's static initialization block since JDK 9.
        DriverManager.getDrivers();
    }

    private final SeaTunnelSink<SeaTunnelRow, WriterStateT, CommT, GlobalCommT> sink;

    private final List<CatalogTable> catalogTables;

    private final int parallelism;

    private final byte[] serializedDirtyRecordCollector;

    public FlinkSink(
            SeaTunnelSink<SeaTunnelRow, WriterStateT, CommT, GlobalCommT> sink,
            List<CatalogTable> catalogTables,
            int parallelism) {
        this(sink, catalogTables, parallelism, NoOpDirtyRecordCollector.INSTANCE);
    }

    public FlinkSink(
            SeaTunnelSink<SeaTunnelRow, WriterStateT, CommT, GlobalCommT> sink,
            List<CatalogTable> catalogTables,
            int parallelism,
            DirtyRecordCollector dirtyRecordCollector) {
        this.sink = sink;
        this.catalogTables = catalogTables;
        this.parallelism = parallelism;
        this.serializedDirtyRecordCollector =
                dirtyRecordCollector != null
                                && !(dirtyRecordCollector instanceof NoOpDirtyRecordCollector)
                        ? SerializationUtils.serialize(dirtyRecordCollector)
                        : null;
    }

    @Override
    public SinkWriter<InputT, CommitWrapper<CommT>, FlinkWriterState<WriterStateT>> createWriter(
            Sink.InitContext context, List<FlinkWriterState<WriterStateT>> states)
            throws IOException {
        DirtyRecordCollector collector =
                serializedDirtyRecordCollector == null
                        ? NoOpDirtyRecordCollector.INSTANCE
                        : SerializationUtils.deserialize(serializedDirtyRecordCollector);
        org.apache.seatunnel.api.sink.SinkWriter.Context stContext =
                new FlinkSinkWriterContext(context, parallelism, collector);
        CatalogTable catalogTable = catalogTables.size() == 1 ? catalogTables.get(0) : null;
        org.apache.seatunnel.api.sink.SinkWriter<SeaTunnelRow, CommT, WriterStateT> rawWriter;
        try {
            if (states == null || states.isEmpty()) {
                rawWriter = sink.createWriter(stContext);
            } else {
                List<WriterStateT> restoredState =
                        states.stream()
                                .map(FlinkWriterState::getState)
                                .collect(Collectors.toList());
                rawWriter = sink.restoreWriter(stContext, restoredState);
            }
        } catch (Throwable failure) {
            if (!(collector instanceof NoOpDirtyRecordCollector)) {
                try {
                    collector.close();
                } catch (Throwable closeFailure) {
                    if (closeFailure != failure) {
                        failure.addSuppressed(closeFailure);
                    }
                }
            }
            throw failure;
        }
        org.apache.seatunnel.api.sink.SinkWriter<SeaTunnelRow, CommT, WriterStateT> writer =
                DirtyDataAwareSinkWriter.wrap(
                        rawWriter,
                        collector,
                        stContext.getIndexOfSubtask(),
                        catalogTable,
                        stContext);
        long initialCheckpointId =
                (states == null || states.isEmpty()) ? 1 : states.get(0).getCheckpointId() + 1;
        try {
            return new FlinkSinkWriter<>(
                    writer, initialCheckpointId, stContext, resolveSinkSupportedTypes());
        } catch (Throwable failure) {
            if (writer instanceof DirtyDataAwareSinkWriter) {
                try {
                    writer.close();
                } catch (Throwable closeFailure) {
                    if (closeFailure != failure) {
                        failure.addSuppressed(closeFailure);
                    }
                }
            }
            throw failure;
        }
    }

    private List<SchemaChangeType> resolveSinkSupportedTypes() {
        if (sink instanceof SupportSchemaEvolutionSink) {
            List<SchemaChangeType> supportedTypes = ((SupportSchemaEvolutionSink) sink).supports();
            return supportedTypes == null ? Collections.emptyList() : supportedTypes;
        }
        // Null distinguishes an unadvertised legacy sink from an explicit empty capability list.
        return null;
    }

    @Override
    public Optional<Committer<CommitWrapper<CommT>>> createCommitter() throws IOException {
        if (commitsInSinkSubtasks(sink)) {
            return sink.createAggregatedCommitter().map(FlinkAggregatedCommitter::new);
        }
        return sink.createCommitter().map(FlinkCommitter::new);
    }

    /** Whether the aggregated committer runs as the local committer, in every sink subtask. */
    boolean commitsInSinkSubtasks() {
        return commitsInSinkSubtasks(sink);
    }

    /**
     * Kafka and Doris had a local committer up to 3.1.0, so they keep one. With a global committer
     * their savepoints would not match on Flink 1.13 when the sink parallelism is above 1, because
     * the operator ids change, and Flink 1.15 to 1.18 would drop the writer state.
     */
    private static boolean commitsInSinkSubtasks(SeaTunnelSink<?, ?, ?, ?> sink) {
        if (sink instanceof MultiTableSink) {
            return ((MultiTableSink) sink)
                    .getSinks().values().stream().allMatch(FlinkSink::commitsInSinkSubtasks);
        }
        return "Kafka".equals(sink.getPluginName()) || "Doris".equals(sink.getPluginName());
    }

    @Override
    public Optional<GlobalCommitter<CommitWrapper<CommT>, GlobalCommT>> createGlobalCommitter()
            throws IOException {
        if (commitsInSinkSubtasks(sink)) {
            return Optional.empty();
        }
        return sink.createAggregatedCommitter().map(FlinkGlobalCommitter::new);
    }

    Optional<GlobalCommitter<CommitWrapper<CommT>, GlobalCommT>> createRecoverableGlobalCommitter(
            RecoveredCommitTracker tracker) throws IOException {
        if (commitsInSinkSubtasks(sink)) {
            return Optional.empty();
        }
        return sink.createAggregatedCommitter()
                .map(committer -> new FlinkGlobalCommitter<>(committer, tracker));
    }

    @Override
    public Optional<SimpleVersionedSerializer<CommitWrapper<CommT>>> getCommittableSerializer() {
        try {
            if (sink.createCommitter().isPresent()
                    || sink.createAggregatedCommitter().isPresent()) {
                return sink.getCommitInfoSerializer().map(CommitWrapperSerializer::new);
            } else {
                return Optional.empty();
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to create Committer or AggregatedCommitter", e);
        }
    }

    @Override
    public Optional<SimpleVersionedSerializer<GlobalCommT>> getGlobalCommittableSerializer() {
        try {
            if (!commitsInSinkSubtasks(sink) && sink.createAggregatedCommitter().isPresent()) {
                return sink.getAggregatedCommitInfoSerializer()
                        .map(FlinkSimpleVersionedSerializer::new);
            } else {
                return Optional.empty();
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to create AggregatedCommitter", e);
        }
    }

    @Override
    public Optional<SimpleVersionedSerializer<FlinkWriterState<WriterStateT>>>
            getWriterStateSerializer() {
        return sink.getWriterStateSerializer().map(FlinkWriterStateSerializer::new);
    }
}
