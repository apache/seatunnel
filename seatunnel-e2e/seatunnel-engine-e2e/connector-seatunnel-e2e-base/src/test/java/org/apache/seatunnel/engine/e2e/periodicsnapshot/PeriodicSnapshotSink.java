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

package org.apache.seatunnel.engine.e2e.periodicsnapshot;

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
 * Test-only sink of {@code PeriodicCheckpointSnapshotFailureIT}.
 *
 * <p>It has no committer, so a parallel-1 pipeline is exactly one split-enumerator task group plus
 * one chained source/sink task group, which fills a fixed-slot pool of two slots. The writer
 * carries the number of consumed rows as checkpoint state and can reject exactly one periodic
 * snapshot on demand. Both are needed to tell a restore from the last completed checkpoint apart
 * from a fresh deployment.
 */
public class PeriodicSnapshotSink extends AbstractSimpleSink<SeaTunnelRow, Long> {

    private final String probeKey;

    public PeriodicSnapshotSink(String probeKey) {
        this.probeKey = probeKey;
    }

    @Override
    public AbstractSinkWriter<SeaTunnelRow, Long> createWriter(SinkWriter.Context context) {
        PeriodicSnapshotProbe.Recorder recorder = PeriodicSnapshotProbe.recorder(probeKey);
        recorder.recordWriterCreation();
        return new PeriodicSnapshotSinkWriter(recorder, 0L);
    }

    /**
     * Recreates the writer from the checkpoint state. {@code AbstractSimpleSink} would drop the
     * states, so the fixture decodes the row counter and reports it, which is how the test proves
     * the restored pipeline resumed from a checkpoint instead of replaying the split.
     */
    @Override
    public SinkWriter<SeaTunnelRow, Void, Long> restoreWriter(
            SinkWriter.Context context, List<Long> states) {
        PeriodicSnapshotProbe.Recorder recorder = PeriodicSnapshotProbe.recorder(probeKey);
        long restoredRows = states == null || states.isEmpty() ? 0L : states.get(0);
        recorder.recordRestore(restoredRows);
        return new PeriodicSnapshotSinkWriter(recorder, restoredRows);
    }

    @Override
    public Optional<Serializer<Long>> getWriterStateSerializer() {
        return Optional.of(new RowCounterSerializer());
    }

    @Override
    public String getPluginName() {
        return PeriodicSnapshotSinkFactory.IDENTIFIER;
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
