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
package org.apache.seatunnel.engine.e2e.finalcheckpointcancel;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.engine.e2e.finalcheckpointcancel.FinalCheckpointCancelProbe.Recorder;

import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * Two-phase-commit probe writer: it stages its row counter as commit info for every barrier and
 * parks inside {@code snapshotState()} while its gate is armed, so a checkpoint stays pending after
 * its barrier was prepared and the sink already consumed every row. Once the gate opens, the task
 * acknowledges the barrier: the sink's committer is task-local, so nothing runs between this method
 * returning and {@code runningTask.ack(barrier)}.
 */
@Slf4j
public class FinalCheckpointCancelHoldSinkWriter implements SinkWriter<SeaTunnelRow, String, Long> {

    private final Recorder recorder;
    private final String probeKey;
    private long rows;

    public FinalCheckpointCancelHoldSinkWriter(
            Recorder recorder, String probeKey, long restoredRows) {
        this.recorder = recorder;
        this.probeKey = probeKey;
        this.rows = restoredRows;
        log.warn(
                "Final-checkpoint hold sink writer opened on key {} with {} restored rows",
                probeKey,
                restoredRows);
    }

    @Override
    public void write(SeaTunnelRow element) {
        rows++;
        recorder.recordWrittenRows(rows);
    }

    /**
     * Stages the row counter of this barrier; the engine hands it to the aggregated committer,
     * which commits it only after the checkpoint became durable.
     */
    @Override
    public Optional<String> prepareCommit() {
        recorder.recordPrepare(rows);
        return Optional.of(Long.toString(rows));
    }

    @Override
    public List<Long> snapshotState(long checkpointId) {
        recorder.recordSnapshot(checkpointId, rows);
        FinalCheckpointCancelGate.awaitRelease(probeKey, checkpointId);
        recorder.recordSnapshotReleased(checkpointId);
        return Collections.singletonList(rows);
    }

    @Override
    public void abortPrepare() {
        recorder.recordAbortPrepare();
    }

    @Override
    public void close() {
        recorder.recordClose();
    }
}
