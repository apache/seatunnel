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

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

/**
 * Stateful test writer that lets {@link SavepointDedupeGate} park one {@code snapshotState} call.
 *
 * <p>The writer state is a row counter, so a savepoint carries a recognizable state. The test does
 * not need the value to restore anything; it only uses the state to prove the savepoint really
 * crossed the task and that the job was not restarted while the duplicate requests were coalesced.
 */
public class SavepointDedupeSinkWriter extends AbstractSinkWriter<SeaTunnelRow, String> {

    private final String key;
    private final SavepointDedupeGate.Window gate;
    private long rows;

    public SavepointDedupeSinkWriter(String key, String restoredState) {
        this.key = key;
        this.gate = SavepointDedupeGate.window(key);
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
        String state = SavepointDedupeGate.STATE_PREFIX + rows;
        gate.onSnapshot(checkpointId, state);
        return Collections.singletonList(state);
    }

    @Override
    public void close() throws IOException {
        // nothing to release
    }

    private static long parseRows(String state) {
        if (state == null || !state.startsWith(SavepointDedupeGate.STATE_PREFIX)) {
            return 0L;
        }
        try {
            return Long.parseLong(state.substring(SavepointDedupeGate.STATE_PREFIX.length()));
        } catch (NumberFormatException e) {
            throw new IllegalStateException("unexpected writer state: " + state, e);
        }
    }

    @Override
    public String toString() {
        return "SavepointDedupeSinkWriter{key=" + key + ", rows=" + rows + '}';
    }
}
