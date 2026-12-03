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

package org.apache.seatunnel.engine.e2e.abortprepare;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * Writer of {@link AbortPrepareProbeSink}.
 *
 * <p>It implements the two-phase-commit side of {@link SinkWriter} by hand instead of extending
 * {@code AbstractSinkWriter}, because that base class declares {@code abortPrepare()} final and a
 * no-op, and the contract under test is exactly whether the engine calls it. The writer keeps a
 * consumed-row counter as its checkpoint state and reports every checkpoint protocol call into
 * {@link AbortPrepareProbe}.
 *
 * <p>When the test arms the writer, the next {@code prepareCommit} stages a payload (as a real 2pc
 * sink would stage a transaction) and then throws. The staged payload can only be rolled back by
 * {@code abortPrepare}; if the engine skips the abort call, the payload stays staged and the next
 * {@code prepareCommit} records a stale-staging violation.
 */
@Slf4j
public class AbortPrepareProbeWriter implements SinkWriter<SeaTunnelRow, Void, Long> {

    /** Keeps the source under backpressure so the job stays in its running path. */
    private static final long ROW_INTERVAL_MILLIS = 2L;

    private final AbortPrepareProbe.Recorder recorder;
    private final int subtaskIndex;
    private long rows;

    /**
     * @param restoredRows the row counter of the checkpoint the writer continues from
     * @param restored whether the writer was recreated from checkpoint state
     */
    public AbortPrepareProbeWriter(
            SinkWriter.Context context, String probeKey, long restoredRows, boolean restored) {
        this.recorder = AbortPrepareProbe.recorder(probeKey);
        this.subtaskIndex = context.getIndexOfSubtask();
        this.rows = restoredRows;
        if (restored) {
            recorder.recordRestore(restoredRows);
        }
        log.warn(
                "Abort-prepare probe writer of subtask {} opened {} with {} rows",
                subtaskIndex,
                restored ? "restored" : "fresh",
                restoredRows);
    }

    /**
     * Consumes rows slowly so the unbounded-in-STREAMING source stays under backpressure for the
     * whole test, the job never reaches its bounded-input terminal path, and every checkpoint has a
     * non-zero row counter that a restore can continue from.
     */
    @Override
    public void write(SeaTunnelRow element) throws IOException {
        rows++;
        try {
            Thread.sleep(ROW_INTERVAL_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(
                    "The abort-prepare probe writer of subtask "
                            + subtaskIndex
                            + " was interrupted",
                    e);
        }
    }

    @Override
    public Optional<Void> prepareCommit() {
        return Optional.empty();
    }

    @Override
    public Optional<Void> prepareCommit(long checkpointId) throws IOException {
        recorder.recordPrepareStart(checkpointId);
        if (recorder.markFailureInjected()) {
            // Stage side effects first, exactly like a 2pc sink that opened a transaction, and then
            // fail: only abortPrepare can roll the stage back.
            recorder.recordStagedPayload(checkpointId);
            log.warn(
                    "Abort-prepare probe writer of subtask {} stages and then fails the preparation"
                            + " of checkpoint {}",
                    subtaskIndex,
                    checkpointId);
            throw new IOException(
                    "Injected prepareCommit failure of checkpoint "
                            + checkpointId
                            + " on subtask "
                            + subtaskIndex);
        }
        return Optional.empty();
    }

    @Override
    public List<Long> snapshotState(long checkpointId) {
        recorder.recordSnapshot(checkpointId, rows);
        return Collections.singletonList(rows);
    }

    @Override
    public void abortPrepare() {
        recorder.recordAbort();
        log.warn(
                "Abort-prepare probe writer of subtask {} received abortPrepare after {} rows",
                subtaskIndex,
                rows);
    }

    @Override
    public void close() {
        log.warn(
                "Abort-prepare probe writer of subtask {} closed after {} rows",
                subtaskIndex,
                rows);
    }
}
