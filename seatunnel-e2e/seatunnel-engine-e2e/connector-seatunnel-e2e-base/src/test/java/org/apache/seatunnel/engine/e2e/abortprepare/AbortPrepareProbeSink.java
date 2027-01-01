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

package org.apache.seatunnel.engine.e2e.abortprepare;

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Optional;

/**
 * Test-only sink of {@code SinkAbortPrepareOnCheckpointFailureIT}.
 *
 * <p>It implements {@link SeaTunnelSink} directly rather than extending {@code AbstractSimpleSink}
 * because the writer has to implement {@code abortPrepare()} itself ({@code AbstractSinkWriter}
 * declares it final and a no-op), while still having no committer and no aggregated committer: a
 * parallelism-1 pipeline is one split-enumerator task group plus one chained source/sink task
 * group, and the writer is the only party that can roll back a failed checkpoint preparation. The
 * writer state is its consumed-row counter, so the restore after the injected failure can be told
 * apart from a fresh deployment.
 *
 * <p>No transform, SQL, connector or format behaviour is involved: the fixture exists to observe
 * the engine's checkpoint failure protocol.
 */
public class AbortPrepareProbeSink implements SeaTunnelSink<SeaTunnelRow, Long, Void, Void> {

    private final String probeKey;

    public AbortPrepareProbeSink(String probeKey) {
        this.probeKey = probeKey;
    }

    @Override
    public SinkWriter<SeaTunnelRow, Void, Long> createWriter(SinkWriter.Context context) {
        return new AbortPrepareProbeWriter(context, probeKey, 0L, false);
    }

    /**
     * Recreates the writer from the checkpoint state the engine assigned to this subtask.
     *
     * <p>Only a restored writer knows the number of rows of the last completed checkpoint, so the
     * test can distinguish an in-place restore from a fresh deployment.
     */
    @Override
    public SinkWriter<SeaTunnelRow, Void, Long> restoreWriter(
            SinkWriter.Context context, List<Long> states) throws IOException {
        long restoredRows = states == null || states.isEmpty() ? 0L : states.get(0);
        return new AbortPrepareProbeWriter(context, probeKey, restoredRows, true);
    }

    @Override
    public Optional<Serializer<Long>> getWriterStateSerializer() {
        return Optional.of(new RowCounterSerializer());
    }

    @Override
    public String getPluginName() {
        return AbortPrepareProbeSinkFactory.IDENTIFIER;
    }

    /** Serializes the writer's consumed-row counter as an 8 byte big-endian value. */
    private static final class RowCounterSerializer implements Serializer<Long> {

        @Override
        public byte[] serialize(Long obj) throws IOException {
            return ByteBuffer.allocate(Long.BYTES).putLong(obj).array();
        }

        @Override
        public Long deserialize(byte[] serialized) throws IOException {
            if (serialized == null || serialized.length != Long.BYTES) {
                throw new IOException(
                        "A restored row counter must be exactly "
                                + Long.BYTES
                                + " bytes, but got "
                                + (serialized == null ? "null" : serialized.length));
            }
            return ByteBuffer.wrap(serialized).getLong();
        }
    }
}
