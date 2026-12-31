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

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

/**
 * Stateful test writer whose {@code snapshotState} acknowledgement is controlled by {@link
 * PartialSavepointStopGate}.
 *
 * <p>The state is a row counter, so a stored savepoint carries a recognizable payload. The parked
 * pipeline keeps the savepoint barrier unacknowledged while its sibling pipeline completes its own
 * savepoint, which is the partial-savepoint window the E2E drives a force stop into.
 */
public class PartialSavepointStopSinkWriter extends AbstractSinkWriter<SeaTunnelRow, String> {

    private final String gateKey;
    private final String recordKey;
    private final PartialSavepointStopGate.Window gate;

    public PartialSavepointStopSinkWriter(String gateKey, String recordKey, String restoredState) {
        this.gateKey = gateKey;
        this.recordKey = recordKey;
        this.gate = PartialSavepointStopGate.window(recordKey);
        if (restoredState != null) {
            this.gate.onRestore(restoredState);
        }
    }

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        gate.onRow();
    }

    @Override
    public List<String> snapshotState(long checkpointId) {
        String state = PartialSavepointStopGate.STATE_PREFIX + gate.rows();
        gate.onSnapshot(checkpointId, state);
        return Collections.singletonList(state);
    }

    @Override
    public void close() throws IOException {
        // nothing to release
    }

    @Override
    public String toString() {
        return "PartialSavepointStopSinkWriter{gate=" + gateKey + ", pipeline=" + recordKey + '}';
    }
}
