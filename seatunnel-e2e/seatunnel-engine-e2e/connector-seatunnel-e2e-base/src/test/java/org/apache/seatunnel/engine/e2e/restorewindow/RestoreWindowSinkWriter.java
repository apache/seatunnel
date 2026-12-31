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

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

/**
 * Stateful test writer that lets {@link RestoreWindowGate} (1) inject a single row failure so the
 * pipeline restores and (2) park the <em>restored</em> writer inside its construction, which is
 * exactly the engine's {@code SeaTunnelSink#restoreWriter} call.
 *
 * <p>The writer state is a tiny counter. That is enough to prove the engine hands the last durably
 * completed checkpoint's state to the restored writer: the state stored for checkpoint {@code N}
 * records the rows written up to {@code N}, the restored writer starts from that value, and the
 * first checkpoint after the restore must report more rows than {@code N} did.
 */
public class RestoreWindowSinkWriter extends AbstractSinkWriter<SeaTunnelRow, String> {

    private static final String STATE_PREFIX = "rows=";

    private final String key;
    private final RestoreWindowGate.Window gate;
    private long rows;

    /** Writer used for the first run: no checkpoint state exists yet. */
    public RestoreWindowSinkWriter(SinkWriter.Context context, String key) {
        this.key = key;
        this.gate = RestoreWindowGate.window(key);
        this.gate.onWriterCreated();
    }

    /**
     * Writer used by the restore path. It records the state the engine assigned to this subtask,
     * starts from it, and then parks until the test releases the restore window.
     */
    public RestoreWindowSinkWriter(SinkWriter.Context context, String key, String restoredState)
            throws InterruptedException {
        this(context, key);
        this.rows = parseRows(restoredState);
        this.gate.onRestored(restoredState);
        this.gate.awaitRestoreRelease();
    }

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        if (gate.consumeWriteFailure()) {
            throw new IOException("injected row failure for restore-window fixture, key=" + key);
        }
        rows++;
        gate.onRowWritten();
    }

    @Override
    public List<String> snapshotState(long checkpointId) {
        String state = STATE_PREFIX + rows;
        gate.onSnapshot(checkpointId, state);
        return Collections.singletonList(state);
    }

    @Override
    public void close() throws IOException {
        // nothing to release
    }

    private static long parseRows(String state) {
        if (state == null || !state.startsWith(STATE_PREFIX)) {
            return 0L;
        }
        try {
            return Long.parseLong(state.substring(STATE_PREFIX.length()));
        } catch (NumberFormatException e) {
            throw new IllegalStateException("unexpected writer state: " + state, e);
        }
    }
}
