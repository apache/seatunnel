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

package org.apache.seatunnel.engine.e2e.snapshotdelay;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

/**
 * Writer of {@link SnapshotDelaySink}: rows are discarded, every barrier is recorded in {@link
 * SnapshotDelayProbe}, and each {@code snapshotState} call sleeps for the configured hold time
 * before returning, which delays the checkpoint acknowledgement of this pipeline's sink task.
 */
@Slf4j
public class SnapshotDelaySinkWriter extends AbstractSinkWriter<SeaTunnelRow, Void> {

    private final long snapshotHoldMs;

    private final String recordKey;

    public SnapshotDelaySinkWriter(long snapshotHoldMs, String recordKey) {
        this.snapshotHoldMs = snapshotHoldMs;
        this.recordKey = recordKey;
    }

    @Override
    public void write(SeaTunnelRow element) {
        // The rows are irrelevant to the contract under test.
    }

    /**
     * Delays the checkpoint acknowledgement of this sink task.
     *
     * <p>WARN on purpose: the module's test logging keeps the root logger at WARN, so this line is
     * visible when a failing run needs to prove that the barrier actually reached the writer.
     */
    @Override
    public List<Void> snapshotState(long checkpointId) throws IOException {
        SnapshotDelayProbe.record(recordKey, checkpointId);
        if (snapshotHoldMs <= 0) {
            return Collections.emptyList();
        }
        log.warn("Delaying checkpoint {} at the test sink for {} ms", checkpointId, snapshotHoldMs);
        try {
            Thread.sleep(snapshotHoldMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(
                    "Interrupted while holding checkpoint " + checkpointId + " at the test sink",
                    e);
        }
        return Collections.emptyList();
    }

    @Override
    public void close() {
        // Nothing to release.
    }
}
