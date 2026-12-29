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

package org.apache.seatunnel.engine.e2e.restoresavepoint;

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSimpleSink;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Optional;

/**
 * Test-only sink of {@code SavepointAfterPipelineRestoreIT}.
 *
 * <p>It has no committer and no aggregated committer, so a parallel-1 pipeline is exactly one split
 * enumerator task group plus one chained source/sink task group. The writer state is the pair
 * {@code (checkpointId, rows)}: carrying the checkpoint id in the state is what lets the test tell
 * which checkpoint a restored writer was handed instead of guessing it from the row counter alone.
 * The id is also what makes the savepoint taken after the in-place restore verifiable: the writer
 * restored from that savepoint must report the very checkpoint id and row counter that the
 * savepoint snapshotted from the post-restore writer.
 */
public class RestoreSavepointProbeSink
        extends AbstractSimpleSink<SeaTunnelRow, RestoreSavepointProbeSink.WriterState> {

    private final String probeKey;

    public RestoreSavepointProbeSink(String probeKey) {
        this.probeKey = probeKey;
    }

    @Override
    public AbstractSinkWriter<SeaTunnelRow, WriterState> createWriter(SinkWriter.Context context) {
        return new RestoreSavepointProbeSinkWriter(
                context,
                probeKey,
                RestoreSavepointProbe.recorder(probeKey).nextGeneration(),
                -1L,
                0L);
    }

    /**
     * Recreates the writer from the checkpoint state. {@code AbstractSimpleSink} drops the states,
     * which would make the restored task indistinguishable from a fresh one, so this fixture
     * decodes the checkpoint id and row counter and hands them to the new writer.
     */
    @Override
    public SinkWriter<SeaTunnelRow, Void, WriterState> restoreWriter(
            SinkWriter.Context context, List<WriterState> states) {
        WriterState state = states == null || states.isEmpty() ? null : states.get(0);
        long restoredCheckpointId = state == null ? -1L : state.getCheckpointId();
        long restoredRows = state == null ? 0L : state.getRows();
        return new RestoreSavepointProbeSinkWriter(
                context,
                probeKey,
                RestoreSavepointProbe.recorder(probeKey).nextGeneration(),
                restoredCheckpointId,
                restoredRows);
    }

    /**
     * The engine only asks the sink to restore writer state when it can deserialize it, so the
     * fixture has to expose a serializer for its state; otherwise the restored task is silently
     * created as a fresh writer.
     */
    @Override
    public Optional<Serializer<WriterState>> getWriterStateSerializer() {
        return Optional.of(new WriterStateSerializer());
    }

    @Override
    public String getPluginName() {
        return RestoreSavepointProbeSinkFactory.IDENTIFIER;
    }

    /** Checkpoint state of the probe writer: the checkpoint it belongs to plus the row counter. */
    public static final class WriterState {

        private final long checkpointId;
        private final long rows;

        public WriterState(long checkpointId, long rows) {
            this.checkpointId = checkpointId;
            this.rows = rows;
        }

        public long getCheckpointId() {
            return checkpointId;
        }

        public long getRows() {
            return rows;
        }

        @Override
        public String toString() {
            return "WriterState{checkpointId=" + checkpointId + ", rows=" + rows + "}";
        }
    }

    /** Serializes a {@link WriterState} as two 8 byte big-endian values. */
    private static final class WriterStateSerializer implements Serializer<WriterState> {

        @Override
        public byte[] serialize(WriterState obj) throws IOException {
            if (obj == null) {
                throw new IOException("A probe writer state must not be null");
            }
            return ByteBuffer.allocate(2 * Long.BYTES)
                    .putLong(obj.getCheckpointId())
                    .putLong(obj.getRows())
                    .array();
        }

        @Override
        public WriterState deserialize(byte[] serialized) throws IOException {
            if (serialized == null || serialized.length != 2 * Long.BYTES) {
                throw new IOException(
                        "A restored probe writer state must be exactly "
                                + (2 * Long.BYTES)
                                + " bytes, but got "
                                + (serialized == null ? "null" : serialized.length));
            }
            ByteBuffer buffer = ByteBuffer.wrap(serialized);
            return new WriterState(buffer.getLong(), buffer.getLong());
        }
    }
}
