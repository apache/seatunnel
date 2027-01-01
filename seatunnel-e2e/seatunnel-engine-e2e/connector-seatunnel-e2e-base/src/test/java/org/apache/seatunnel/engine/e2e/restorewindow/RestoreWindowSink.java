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

package org.apache.seatunnel.engine.e2e.restorewindow;

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSimpleSink;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/**
 * Test-only stateful sink used to observe the checkpoint scheduling window of a pipeline restore.
 *
 * <p>It keeps one serializable counter as writer state and has no committers, so a pipeline is one
 * chained source-and-sink task plus the split enumerator. The writer implementation provides the
 * two hooks the test needs: an armable row failure and a parking restore step, see {@link
 * RestoreWindowSinkWriter}.
 */
public class RestoreWindowSink extends AbstractSimpleSink<SeaTunnelRow, String> {

    private final String key;

    public RestoreWindowSink(String key) {
        this.key = key;
    }

    @Override
    public RestoreWindowSinkWriter createWriter(SinkWriter.Context context) throws IOException {
        return new RestoreWindowSinkWriter(context, key);
    }

    @Override
    public SinkWriter<SeaTunnelRow, Void, String> restoreWriter(
            SinkWriter.Context context, List<String> states) throws IOException {
        try {
            String restoredState = states == null || states.isEmpty() ? null : states.get(0);
            return new RestoreWindowSinkWriter(context, key, restoredState);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted while holding the restore window", e);
        }
    }

    @Override
    public Optional<Serializer<String>> getWriterStateSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }

    @Override
    public String getPluginName() {
        return RestoreWindowSinkFactory.IDENTIFIER;
    }
}
