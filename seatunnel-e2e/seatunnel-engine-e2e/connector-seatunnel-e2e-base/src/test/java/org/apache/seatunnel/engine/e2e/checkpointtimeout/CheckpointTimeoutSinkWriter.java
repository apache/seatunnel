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

package org.apache.seatunnel.engine.e2e.checkpointtimeout;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

/**
 * Stateful test writer that lets {@link CheckpointTimeoutGate} park one {@code snapshotState} call.
 *
 * <p>The writer state is a row counter, so the test can tell which completed checkpoint a restored
 * writer came from. A timed-out checkpoint must never become a restore point, so the writer that
 * comes back after the timeout must carry the last <em>completed</em> checkpoint's counter.
 */
public class CheckpointTimeoutSinkWriter extends AbstractSinkWriter<SeaTunnelRow, String> {

    private final String key;
    private final CheckpointTimeoutGate.Window gate;
    private long rows;

    public CheckpointTimeoutSinkWriter(String key, String restoredState) {
        this.key = key;
        this.gate = CheckpointTimeoutGate.window(key);
        this.rows = parseRows(restoredState);
        if (restoredState != null) {
            this.gate.onRestored(restoredState);
        }
    }

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        rows++;
    }

    @Override
    public List<String> snapshotState(long checkpointId) {
        String state = CheckpointTimeoutGate.STATE_PREFIX + rows;
        gate.onSnapshot(checkpointId, state);
        return Collections.singletonList(state);
    }

    @Override
    public void close() throws IOException {
        // nothing to release
    }

    private static long parseRows(String state) {
        if (state == null || !state.startsWith(CheckpointTimeoutGate.STATE_PREFIX)) {
            return 0L;
        }
        try {
            return Long.parseLong(state.substring(CheckpointTimeoutGate.STATE_PREFIX.length()));
        } catch (NumberFormatException e) {
            throw new IllegalStateException("unexpected writer state: " + state, e);
        }
    }

    @Override
    public String toString() {
        return "CheckpointTimeoutSinkWriter{key=" + key + ", rows=" + rows + '}';
    }
}
