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

package org.apache.seatunnel.engine.e2e.restorefailure;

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
 * Test-only sink of {@code FailedRestoreWriterIT}.
 *
 * <p>Its writer carries the number of consumed rows as checkpoint state, so a savepoint has state
 * to hand back. When the test arms the probe key, {@link #restoreWriter(SinkWriter.Context, List)}
 * throws instead of creating a writer, which is the failure the engine has to turn into a failed
 * restored job rather than a silent fresh deployment.
 */
public class RestoreFailingSink extends AbstractSimpleSink<SeaTunnelRow, Long> {

    private final String probeKey;

    public RestoreFailingSink(String probeKey) {
        this.probeKey = probeKey;
    }

    @Override
    public AbstractSinkWriter<SeaTunnelRow, Long> createWriter(SinkWriter.Context context) {
        RestoreFailureProbe.Recorder recorder = RestoreFailureProbe.recorder(probeKey);
        recorder.recordWriterCreation();
        return new RestoreFailingSinkWriter(recorder, 0L);
    }

    /**
     * Recreates the writer from the savepoint state, or rejects the restore on demand.
     *
     * <p>The rejection must not be softened into a fresh writer: that would replay the source from
     * the beginning and silently break exactly-once delivery, so the test asserts both the failed
     * job and the untouched writer-creation counter.
     */
    @Override
    public SinkWriter<SeaTunnelRow, Void, Long> restoreWriter(
            SinkWriter.Context context, List<Long> states) {
        RestoreFailureProbe.Recorder recorder = RestoreFailureProbe.recorder(probeKey);
        int attempt = recorder.recordRestoreAttempt();
        if (recorder.isRestoreFailureArmed()) {
            throw new IllegalStateException(
                    RestoreFailureProbe.RESTORE_FAILURE_MESSAGE + " (attempt " + attempt + ")");
        }
        long restoredRows = states == null || states.isEmpty() ? 0L : states.get(0);
        recorder.recordWriterCreation();
        return new RestoreFailingSinkWriter(recorder, restoredRows);
    }

    @Override
    public Optional<Serializer<Long>> getWriterStateSerializer() {
        return Optional.of(new RowCounterSerializer());
    }

    @Override
    public String getPluginName() {
        return RestoreFailingSinkFactory.IDENTIFIER;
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
