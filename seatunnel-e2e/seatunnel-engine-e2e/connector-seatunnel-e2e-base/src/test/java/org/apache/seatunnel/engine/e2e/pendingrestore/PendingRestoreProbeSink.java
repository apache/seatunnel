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

package org.apache.seatunnel.engine.e2e.pendingrestore;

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
 * Test-only sink of {@code SavepointRestorePendingFailoverIT}.
 *
 * <p>It has no committer and no aggregated committer, so a parallel-1 pipeline is exactly one split
 * enumerator task group plus one chained source/sink task group: two fixed slots, which is what
 * lets one holder job fill the pool of the only worker. The writer reports every writer creation,
 * every checkpoint snapshot and the source offset of every row it consumes into {@link
 * PendingRestoreProbe}, and carries the number of rows it already consumed in its checkpoint state,
 * so the test can tell a savepoint restore from a fresh deployment and a resumed source reader from
 * one that replays input from before the savepoint.
 */
public class PendingRestoreProbeSink extends AbstractSimpleSink<SeaTunnelRow, Long> {

    private final String probeKey;

    public PendingRestoreProbeSink(String probeKey) {
        this.probeKey = probeKey;
    }

    @Override
    public AbstractSinkWriter<SeaTunnelRow, Long> createWriter(SinkWriter.Context context) {
        PendingRestoreProbe.recorder(probeKey).recordCreate();
        return new PendingRestoreProbeSinkWriter(context, probeKey, 0L, false);
    }

    /**
     * Recreates the writer from the checkpoint state. {@code AbstractSimpleSink} drops the states,
     * which would make a restored writer indistinguishable from a fresh one, so this fixture
     * decodes the row counter and reports the restore event to the probe.
     */
    @Override
    public SinkWriter<SeaTunnelRow, Void, Long> restoreWriter(
            SinkWriter.Context context, List<Long> states) {
        long restoredRows = states == null || states.isEmpty() ? 0L : states.get(0);
        PendingRestoreProbe.recorder(probeKey).recordRestore(restoredRows);
        return new PendingRestoreProbeSinkWriter(context, probeKey, restoredRows, true);
    }

    /**
     * The engine only asks the sink to restore writer state when it can deserialize it, so the
     * fixture has to expose a serializer for its {@code Long} row counter; otherwise a restored
     * task would silently be created with no state.
     */
    @Override
    public Optional<Serializer<Long>> getWriterStateSerializer() {
        return Optional.of(new RowCounterSerializer());
    }

    @Override
    public String getPluginName() {
        return PendingRestoreProbeSinkFactory.IDENTIFIER;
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
