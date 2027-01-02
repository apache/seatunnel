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

package org.apache.seatunnel.engine.e2e.savepointdedupe;

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSimpleSink;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/**
 * Test-only stateful sink used to observe duplicate savepoint requests.
 *
 * <p>It keeps a single serializable counter as writer state and has no committers, so the pipeline
 * is one chained source-and-sink task plus the split enumerator. {@link SavepointDedupeSinkWriter}
 * parks inside {@code snapshotState} when the test arms it, which is what keeps the first savepoint
 * operation in flight while the duplicate request arrives.
 */
public class SavepointDedupeSink extends AbstractSimpleSink<SeaTunnelRow, String> {

    private final String key;

    public SavepointDedupeSink(String key) {
        this.key = key;
    }

    @Override
    public SavepointDedupeSinkWriter createWriter(SinkWriter.Context context) throws IOException {
        return new SavepointDedupeSinkWriter(key, null);
    }

    @Override
    public SinkWriter<SeaTunnelRow, Void, String> restoreWriter(
            SinkWriter.Context context, List<String> states) throws IOException {
        String restoredState = states == null || states.isEmpty() ? null : states.get(0);
        return new SavepointDedupeSinkWriter(key, restoredState);
    }

    @Override
    public Optional<Serializer<String>> getWriterStateSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }

    @Override
    public String getPluginName() {
        return SavepointDedupeSinkFactory.IDENTIFIER;
    }
}
