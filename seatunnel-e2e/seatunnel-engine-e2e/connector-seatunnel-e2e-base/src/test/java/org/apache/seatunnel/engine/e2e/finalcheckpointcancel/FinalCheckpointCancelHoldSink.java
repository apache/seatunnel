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
package org.apache.seatunnel.engine.e2e.finalcheckpointcancel;

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;

/**
 * Test-only sink whose writer parks in {@code snapshotState()} while its gate is armed and whose
 * aggregated committer records every commit. The row counter is the only state: it is the writer
 * state and the commit info, so a commit can be read as "rows this checkpoint would publish".
 */
public class FinalCheckpointCancelHoldSink
        implements SeaTunnelSink<SeaTunnelRow, Long, String, String> {

    private final String probeKey;

    public FinalCheckpointCancelHoldSink(String probeKey) {
        this.probeKey = probeKey;
    }

    @Override
    public String getPluginName() {
        return FinalCheckpointCancelHoldSinkFactory.IDENTIFIER;
    }

    @Override
    public SinkWriter<SeaTunnelRow, String, Long> createWriter(SinkWriter.Context context) {
        FinalCheckpointCancelProbe.recorder(probeKey).recordWriterCreation();
        return new FinalCheckpointCancelHoldSinkWriter(
                FinalCheckpointCancelProbe.recorder(probeKey), probeKey, 0L);
    }

    @Override
    public SinkWriter<SeaTunnelRow, String, Long> restoreWriter(
            SinkWriter.Context context, List<Long> states) {
        FinalCheckpointCancelProbe.Recorder recorder =
                FinalCheckpointCancelProbe.recorder(probeKey);
        recorder.recordWriterCreation();
        long restoredRows = states == null || states.isEmpty() ? 0L : states.get(0);
        return new FinalCheckpointCancelHoldSinkWriter(recorder, probeKey, restoredRows);
    }

    @Override
    public Optional<Serializer<Long>> getWriterStateSerializer() {
        return Optional.of(new RowCounterSerializer());
    }

    @Override
    public Optional<Serializer<String>> getCommitInfoSerializer() {
        return Optional.of(new RowCountSerializer());
    }

    @Override
    public Optional<SinkAggregatedCommitter<String, String>> createAggregatedCommitter() {
        return Optional.of(new FinalCheckpointCancelAggregatedCommitter(probeKey));
    }

    @Override
    public Optional<Serializer<String>> getAggregatedCommitInfoSerializer() {
        return Optional.of(new RowCountSerializer());
    }

    /** Serializes the writer's row counter as an 8 byte big-endian value. */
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

    /** Serializes commit info, the decimal row counter, as plain UTF-8 text. */
    static final class RowCountSerializer implements Serializer<String> {
        @Override
        public byte[] serialize(String obj) throws IOException {
            return obj.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public String deserialize(byte[] serialized) throws IOException {
            if (serialized == null) {
                throw new IOException("A commit info must not be null");
            }
            return new String(serialized, StandardCharsets.UTF_8);
        }
    }
}
