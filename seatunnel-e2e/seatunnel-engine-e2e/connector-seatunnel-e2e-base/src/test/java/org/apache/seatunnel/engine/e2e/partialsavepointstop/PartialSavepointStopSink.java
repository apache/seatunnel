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

package org.apache.seatunnel.engine.e2e.partialsavepointstop;

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSimpleSink;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/**
 * Test-only stateful sink used by the partial-savepoint force-stop E2E.
 *
 * <p>The sink has one serializable writer state and no committer, so each pipeline of the job is
 * exactly one chained source-and-sink task group plus its split enumerator. Whether the writer
 * acknowledges or parks a checkpoint barrier is decided by the test through {@link
 * PartialSavepointStopGate}, which lets one pipeline finish its savepoint while its sibling stays
 * unacknowledged.
 */
public class PartialSavepointStopSink extends AbstractSimpleSink<SeaTunnelRow, String> {

    private final String gateKey;
    private final String recordKey;

    public PartialSavepointStopSink(String gateKey, String recordKey) {
        this.gateKey = gateKey;
        this.recordKey = recordKey;
    }

    @Override
    public PartialSavepointStopSinkWriter createWriter(SinkWriter.Context context)
            throws IOException {
        return new PartialSavepointStopSinkWriter(gateKey, recordKey, null);
    }

    @Override
    public SinkWriter<SeaTunnelRow, Void, String> restoreWriter(
            SinkWriter.Context context, List<String> states) throws IOException {
        String restoredState = states == null || states.isEmpty() ? null : states.get(0);
        return new PartialSavepointStopSinkWriter(gateKey, recordKey, restoredState);
    }

    @Override
    public Optional<Serializer<String>> getWriterStateSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }

    @Override
    public String getPluginName() {
        return PartialSavepointStopSinkFactory.IDENTIFIER;
    }
}
