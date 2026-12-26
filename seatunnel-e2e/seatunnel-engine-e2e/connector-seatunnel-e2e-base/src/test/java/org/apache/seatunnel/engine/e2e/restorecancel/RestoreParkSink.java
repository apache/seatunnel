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

package org.apache.seatunnel.engine.e2e.restorecancel;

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
 * Test-only sink for {@link org.apache.seatunnel.engine.e2e.CancelDuringRestoreIT}.
 *
 * <p>It carries the number of rows the writer already received as its checkpoint state, so a
 * restored writer is distinguishable from a fresh deployment: the restored writer receives the
 * savepoint's counter instead of 0. It has no committer, so the checkpoint state is the only thing
 * the engine has to replay into the new writer.
 */
public class RestoreParkSink extends AbstractSimpleSink<SeaTunnelRow, Long> {

    public static final String IDENTIFIER = "RestoreParkSink";

    @Override
    public String getPluginName() {
        return IDENTIFIER;
    }

    @Override
    public AbstractSinkWriter<SeaTunnelRow, Long> createWriter(SinkWriter.Context context) {
        return new RestoreParkSinkWriter(context.getIndexOfSubtask(), 0L, false);
    }

    /**
     * Recreates the writer from the checkpoint state. {@code AbstractSimpleSink} drops the states,
     * which would make the restored task indistinguishable from a fresh one, so this fixture
     * decodes the row counter and hands it to the new writer.
     */
    @Override
    public SinkWriter<SeaTunnelRow, Void, Long> restoreWriter(
            SinkWriter.Context context, List<Long> states) {
        long restoredRows = states == null || states.isEmpty() ? 0L : states.get(0);
        return new RestoreParkSinkWriter(context.getIndexOfSubtask(), restoredRows, true);
    }

    /**
     * The engine only asks the sink to restore writer state when it can deserialize it, so the
     * fixture has to expose a serializer for its {@code Long} row counter; otherwise the restored
     * task is silently created as a fresh writer.
     */
    @Override
    public Optional<Serializer<Long>> getWriterStateSerializer() {
        return Optional.of(new RowCounterSerializer());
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
                                + " bytes long, but got "
                                + (serialized == null ? "null" : serialized.length));
            }
            return ByteBuffer.wrap(serialized).getLong();
        }
    }
}
