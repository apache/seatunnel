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

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.DirtyDataAwareSinkWriter;
import org.apache.seatunnel.api.sink.DirtyRecordCollector;
import org.apache.seatunnel.api.sink.NoOpDirtyRecordCollector;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SupportSchemaEvolutionSink;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.schema.SchemaChangeType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.translation.flink.serialization.EmptyFlinkWriterStateSerializer;
import org.apache.seatunnel.translation.flink.serialization.FlinkWriterStateSerializer;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.CommitterInitContext;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.StatefulSinkWriter;
import org.apache.flink.api.connector.sink2.SupportsCommitter;
import org.apache.flink.api.connector.sink2.SupportsWriterState;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.connector.sink2.SupportsPostCommitTopology;
import org.apache.flink.streaming.api.datastream.DataStream;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

public class FlinkSink<CommT, WriterStateT, GlobalCommT>
        implements Sink<SeaTunnelRow>,
                SupportsCommitter<CommitWrapper<CommT>>,
                SupportsPostCommitTopology<CommitWrapper<CommT>>,
                SupportsWriterState<SeaTunnelRow, FlinkWriterState<WriterStateT>> {

    private final SeaTunnelSink<SeaTunnelRow, WriterStateT, CommT, GlobalCommT> seaTunnelSink;
    private final List<CatalogTable> catalogTables;
    private final int parallelism;
    private final DirtyRecordCollector dirtyRecordCollector;

    @SuppressWarnings("unchecked")
    public FlinkSink(
            SeaTunnelSink<?, ?, ?, ?> seaTunnelSink,
            List<CatalogTable> catalogTables,
            int parallelism) {
        this(seaTunnelSink, catalogTables, parallelism, NoOpDirtyRecordCollector.INSTANCE);
    }

    public FlinkSink(
            SeaTunnelSink<?, ?, ?, ?> seaTunnelSink,
            List<CatalogTable> catalogTables,
            int parallelism,
            DirtyRecordCollector dirtyRecordCollector) {
        this.seaTunnelSink =
                (SeaTunnelSink<SeaTunnelRow, WriterStateT, CommT, GlobalCommT>) seaTunnelSink;
        this.catalogTables = catalogTables;
        this.parallelism = parallelism;
        this.dirtyRecordCollector =
                dirtyRecordCollector != null
                        ? dirtyRecordCollector
                        : NoOpDirtyRecordCollector.INSTANCE;
    }

    @Override
    public SinkWriter<SeaTunnelRow> createWriter(Sink.InitContext initContext) throws IOException {
        // This is the deprecated method that we must implement
        // We'll delegate to the WriterInitContext version by wrapping the context
        if (initContext instanceof WriterInitContext) {
            return createWriter((WriterInitContext) initContext);
        } else {
            throw new UnsupportedOperationException(
                    "createWriter(InitContext) requires WriterInitContext in this implementation");
        }
    }

    @Override
    public SinkWriter<SeaTunnelRow> createWriter(WriterInitContext context) throws IOException {
        FlinkSinkWriterContext writerContext =
                new FlinkSinkWriterContext(context, parallelism, dirtyRecordCollector);
        CatalogTable catalogTable = catalogTables.size() == 1 ? catalogTables.get(0) : null;

        org.apache.seatunnel.api.sink.SinkWriter<SeaTunnelRow, CommT, WriterStateT>
                seatunnelWriter =
                        DirtyDataAwareSinkWriter.wrap(
                                seaTunnelSink.createWriter(writerContext),
                                dirtyRecordCollector,
                                writerContext.getIndexOfSubtask(),
                                catalogTable,
                                writerContext);

        return new FlinkSinkWriter<>(
                seatunnelWriter, context, writerContext, 1, resolveSinkSupportedTypes());
    }

    @Override
    public Committer<CommitWrapper<CommT>> createCommitter(CommitterInitContext context)
            throws IOException {
        Optional<SinkCommitter<CommT>> local = seaTunnelSink.createCommitter();
        if (local.isPresent()) {
            return new FlinkCommitter<>(local.get());
        }
        return seaTunnelSink.createAggregatedCommitter().isPresent() ? new NoOpCommitter<>() : null;
    }

    @Override
    public void addPostCommitTopology(
            DataStream<CommittableMessage<CommitWrapper<CommT>>> committables) {
        try {
            if (seaTunnelSink.createCommitter().isPresent()
                    || !seaTunnelSink.createAggregatedCommitter().isPresent()) {
                return;
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot create aggregated committer topology", e);
        }
        committables
                .global()
                .transform(
                        "Global Committer",
                        Types.VOID,
                        new FlinkGlobalAggregatedCommitterOperator<CommT, GlobalCommT>(
                                this::createGlobalAggregatedCommitter,
                                this::getCommittableSerializer))
                .setParallelism(1);
    }

    private SinkAggregatedCommitter<CommT, GlobalCommT> createGlobalAggregatedCommitter() {
        try {
            return seaTunnelSink
                    .createAggregatedCommitter()
                    .orElseThrow(() -> new IllegalStateException("Missing aggregated committer"));
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot create aggregated committer", e);
        }
    }

    private static class NoOpCommitter<C> implements Committer<CommitWrapper<C>> {
        @Override
        public void commit(Collection<CommitRequest<CommitWrapper<C>>> requests) {
            // Flink forwards these committables to the checkpointed global operator.
            requests.forEach(CommitRequest::signalAlreadyCommitted);
        }

        @Override
        public void close() {}
    }

    @Override
    public SimpleVersionedSerializer<CommitWrapper<CommT>> getCommittableSerializer() {
        try {
            if (seaTunnelSink.createCommitter().isPresent()
                    || seaTunnelSink.createAggregatedCommitter().isPresent()) {
                return seaTunnelSink
                        .getCommitInfoSerializer()
                        .map(CheckpointCommitWrapperSerializer::new)
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "Committer is present but commit serializer is missing"));
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        // No committer path: still need a non-null serializer to satisfy Flink sink2 contract.
        return new CheckpointCommitWrapperSerializer<>(new NoOpCommitSerializer<>());
    }

    /**
     * Minimal no-op serializer to satisfy Flink's serializer requirement when no committer is used.
     */
    private static class NoOpCommitSerializer<T> implements Serializer<T> {
        @Override
        public byte[] serialize(T obj) {
            return new byte[0];
        }

        @Override
        public T deserialize(byte[] bytes) {
            return null;
        }
    }

    // SupportsWriterState interface methods
    @Override
    public StatefulSinkWriter<SeaTunnelRow, FlinkWriterState<WriterStateT>> restoreWriter(
            WriterInitContext context, Collection<FlinkWriterState<WriterStateT>> recoveredState)
            throws IOException {
        FlinkSinkWriterContext writerContext =
                new FlinkSinkWriterContext(context, parallelism, dirtyRecordCollector);
        CatalogTable catalogTable = catalogTables.size() == 1 ? catalogTables.get(0) : null;

        if (recoveredState == null || recoveredState.isEmpty()) {
            // No state to restore, create new writer
            org.apache.seatunnel.api.sink.SinkWriter<SeaTunnelRow, CommT, WriterStateT>
                    seatunnelWriter =
                            DirtyDataAwareSinkWriter.wrap(
                                    seaTunnelSink.createWriter(writerContext),
                                    dirtyRecordCollector,
                                    writerContext.getIndexOfSubtask(),
                                    catalogTable,
                                    writerContext);
            return new FlinkSinkWriter<>(
                    seatunnelWriter, context, writerContext, 1, resolveSinkSupportedTypes());
        } else {
            // Restore from state
            List<WriterStateT> states =
                    recoveredState.stream()
                            .map(FlinkWriterState::getState)
                            .collect(Collectors.toList());

            // Find the maximum checkpoint ID from all recovered states to ensure consistency
            long maxCheckpointId =
                    recoveredState.stream()
                            .mapToLong(FlinkWriterState::getCheckpointId)
                            .max()
                            .orElse(0L);

            // Start from the next checkpoint ID after the maximum recovered checkpoint
            long nextCheckpointId = maxCheckpointId + 1;

            org.apache.seatunnel.api.sink.SinkWriter<SeaTunnelRow, CommT, WriterStateT>
                    seatunnelWriter =
                            DirtyDataAwareSinkWriter.wrap(
                                    seaTunnelSink.restoreWriter(writerContext, states),
                                    dirtyRecordCollector,
                                    writerContext.getIndexOfSubtask(),
                                    catalogTable,
                                    writerContext);

            return new FlinkSinkWriter<>(
                    seatunnelWriter,
                    context,
                    writerContext,
                    nextCheckpointId,
                    resolveSinkSupportedTypes());
        }
    }

    private List<SchemaChangeType> resolveSinkSupportedTypes() {
        if (seaTunnelSink instanceof SupportSchemaEvolutionSink) {
            List<SchemaChangeType> supportedTypes =
                    ((SupportSchemaEvolutionSink) seaTunnelSink).supports();
            return supportedTypes == null ? Collections.emptyList() : supportedTypes;
        }
        // Null distinguishes an unadvertised legacy sink from an explicit empty capability list.
        return null;
    }

    @Override
    public SimpleVersionedSerializer<FlinkWriterState<WriterStateT>> getWriterStateSerializer() {
        if (seaTunnelSink.getWriterStateSerializer().isPresent()) {
            return new FlinkWriterStateSerializer<>(seaTunnelSink.getWriterStateSerializer().get());
        } else {
            return new EmptyFlinkWriterStateSerializer<>();
        }
    }
}
