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

package org.apache.seatunnel.engine.e2e.jobisolation;

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.engine.server.task.record.Barrier;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Optional;

/**
 * Test-only sink used by {@code JobCheckpointIsolationIT} as a checkpoint observation point.
 *
 * <p>The sink is deliberately trivial as a sink: it discards rows and keeps a row counter as its
 * writer state. All of its behaviour exists to make the engine's checkpoint path observable - the
 * writer appends to {@code probe_file} every time a checkpoint barrier reaches it, and it can fail
 * exactly one {@code snapshotState} call so the test can drive a real checkpoint error without
 * touching engine code.
 *
 * <p>The writer state serializer is exposed because the engine only persists and hands back writer
 * state when {@code SeaTunnelSink#getWriterStateSerializer()} is present; without it the restore
 * would create a fresh writer and the test could not distinguish "restored" from "started again".
 */
public class CheckpointIsolationProbeSink
        implements SeaTunnelSink<SeaTunnelRow, Integer, String, Void> {

    private final String probeFile;
    private final String failMarker;
    private final long restoreGateMillis;

    public CheckpointIsolationProbeSink(
            String probeFile, String failMarker, long restoreGateMillis) {
        this.probeFile = probeFile;
        this.failMarker = failMarker;
        this.restoreGateMillis = restoreGateMillis;
    }

    @Override
    public CheckpointIsolationProbeSinkWriter createWriter(SinkWriter.Context context) {
        return new CheckpointIsolationProbeSinkWriter(path(probeFile), path(failMarker), context);
    }

    @Override
    public SinkWriter<SeaTunnelRow, String, Integer> restoreWriter(
            SinkWriter.Context context, List<Integer> states) throws IOException {
        CheckpointIsolationProbeSinkWriter writer =
                new CheckpointIsolationProbeSinkWriter(path(probeFile), path(failMarker), context);
        try {
            writer.restored(states, restoreGateMillis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted while restoring the probe sink writer", e);
        }
        return writer;
    }

    @Override
    public Optional<SinkCommitter<String>> createCommitter() {
        return Optional.of(
                new SinkCommitter<String>() {
                    @Override
                    public List<String> commit(List<String> transactions) {
                        for (String transaction : transactions) {
                            CheckpointIsolationProbeLog.append(
                                    path(probeFile),
                                    CheckpointIsolationProbeLog.COMMIT,
                                    Barrier.PREPARE_CLOSE_BARRIER_ID,
                                    transaction);
                        }
                        return List.of();
                    }

                    @Override
                    public void abort(List<String> transactions) {}
                });
    }

    @Override
    public Optional<Serializer<Integer>> getWriterStateSerializer() {
        boolean large = Files.exists(CheckpointIsolationProbeLog.largeStateMarker(path(probeFile)));
        return Optional.of(new IntegerStateSerializer(large));
    }

    @Override
    public String getPluginName() {
        return CheckpointIsolationProbeSinkFactory.IDENTIFIER;
    }

    private static Path path(String value) {
        return value == null || value.isEmpty() ? null : Paths.get(value);
    }

    /** Serializer of the writer state, i.e. the number of rows the writer has consumed. */
    static class IntegerStateSerializer implements Serializer<Integer> {
        private final int stateBytes;

        IntegerStateSerializer(boolean large) {
            // Exercise a real checkpoint between the ordinary and checkpoint frame limits.
            stateBytes = large ? 40 * 1024 * 1024 : Integer.BYTES;
        }

        @Override
        public byte[] serialize(Integer obj) throws IOException {
            return ByteBuffer.allocate(stateBytes)
                    .putInt(stateBytes - Integer.BYTES, obj == null ? 0 : obj)
                    .array();
        }

        @Override
        public Integer deserialize(byte[] serialized) throws IOException {
            if (serialized == null || serialized.length != stateBytes) {
                throw new IOException("invalid probe sink writer state");
            }
            return ByteBuffer.wrap(serialized).getInt(stateBytes - Integer.BYTES);
        }
    }
}
