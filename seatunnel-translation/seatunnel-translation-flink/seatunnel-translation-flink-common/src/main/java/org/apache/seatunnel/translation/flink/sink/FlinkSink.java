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

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.DirtyDataAwareSinkWriter;
import org.apache.seatunnel.api.sink.DirtyRecordCollector;
import org.apache.seatunnel.api.sink.NoOpDirtyRecordCollector;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SupportSchemaEvolutionSink;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.schema.SchemaChangeType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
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
import java.nio.ByteBuffer;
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

    private final DirtyRecordCollector dirtyRecordCollector;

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
        this.dirtyRecordCollector =
                dirtyRecordCollector != null
                        ? dirtyRecordCollector
                        : NoOpDirtyRecordCollector.INSTANCE;
    }

    @Override
    public SinkWriter<InputT, CommitWrapper<CommT>, FlinkWriterState<WriterStateT>> createWriter(
            Sink.InitContext context, List<FlinkWriterState<WriterStateT>> states)
            throws IOException {
        org.apache.seatunnel.api.sink.SinkWriter.Context stContext =
                new FlinkSinkWriterContext(context, parallelism, dirtyRecordCollector);
        CatalogTable catalogTable = catalogTables.size() == 1 ? catalogTables.get(0) : null;
        if (states == null || states.isEmpty()) {
            org.apache.seatunnel.api.sink.SinkWriter<SeaTunnelRow, CommT, WriterStateT> writer =
                    DirtyDataAwareSinkWriter.wrap(
                            sink.createWriter(stContext),
                            dirtyRecordCollector,
                            stContext.getIndexOfSubtask(),
                            catalogTable,
                            stContext);
            return new FlinkSinkWriter<>(writer, 1, stContext, resolveSinkSupportedTypes());
        } else {
            List<WriterStateT> restoredState =
                    states.stream().map(FlinkWriterState::getState).collect(Collectors.toList());
            org.apache.seatunnel.api.sink.SinkWriter<SeaTunnelRow, CommT, WriterStateT> writer =
                    DirtyDataAwareSinkWriter.wrap(
                            sink.restoreWriter(stContext, restoredState),
                            dirtyRecordCollector,
                            stContext.getIndexOfSubtask(),
                            catalogTable,
                            stContext);
            return new FlinkSinkWriter<>(
                    writer,
                    states.get(0).getCheckpointId() + 1,
                    stContext,
                    resolveSinkSupportedTypes());
        }
    }

    SeaTunnelSink<SeaTunnelRow, WriterStateT, CommT, GlobalCommT> getSink() {
        return sink;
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
        return sink.createCommitter().map(FlinkCommitter::new);
    }

    @Override
    public Optional<GlobalCommitter<CommitWrapper<CommT>, GlobalCommT>> createGlobalCommitter()
            throws IOException {
        return sink.createAggregatedCommitter().map(FlinkGlobalCommitter::new);
    }

    Optional<GlobalCommitter<CommitWrapper<CommT>, GlobalCommT>> createRecoverableGlobalCommitter(
            RecoveredCommitTracker tracker) throws IOException {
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
            if (sink.createAggregatedCommitter().isPresent()) {
                return sink.getAggregatedCommitInfoSerializer()
                        .map(GlobalCommittableSerializer::new);
            } else {
                return Optional.empty();
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to create AggregatedCommitter", e);
        }
    }

    /**
     * Reads the state of the global committer. On Flink 1.13 it can also be handed the state of the
     * local committer of a release where the sink committed through {@link #createCommitter()}: the
     * global committer then takes the place of that committer in the operator chain, gets its
     * operator id and restores its state. Both serializers report version 0, so such a commit info
     * is recognized by the length prefix {@link CommitWrapperSerializer} writes, and is turned into
     * a global committable with {@link SinkAggregatedCommitter#combine}.
     */
    private final class GlobalCommittableSerializer
            extends FlinkSimpleVersionedSerializer<GlobalCommT> {

        private SinkAggregatedCommitter<CommT, GlobalCommT> combiner;

        private GlobalCommittableSerializer(Serializer<GlobalCommT> serializer) {
            super(serializer);
        }

        @Override
        public GlobalCommT deserialize(int version, byte[] serialized) throws IOException {
            try {
                return super.deserialize(version, serialized);
            } catch (IOException | RuntimeException e) {
                Optional<Serializer<CommT>> commitInfoSerializer = sink.getCommitInfoSerializer();
                if (!commitInfoSerializer.isPresent()
                        || serialized.length < Integer.BYTES
                        || ByteBuffer.wrap(serialized).getInt()
                                != serialized.length - Integer.BYTES) {
                    throw e;
                }
                CommT commitInfo =
                        new CommitWrapperSerializer<>(commitInfoSerializer.get())
                                .deserialize(version, serialized)
                                .getCommit();
                if (combiner == null) {
                    // combine only groups commit infos, so the committer is not initialized
                    combiner = sink.createAggregatedCommitter().get();
                }
                log.info(
                        "Restored a commit info of the sink committer into the aggregated committer");
                return combiner.combine(Collections.singletonList(commitInfo));
            }
        }
    }

    @Override
    public Optional<SimpleVersionedSerializer<FlinkWriterState<WriterStateT>>>
            getWriterStateSerializer() {
        return sink.getWriterStateSerializer().map(FlinkWriterStateSerializer::new);
    }
}
