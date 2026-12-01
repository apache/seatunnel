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

package org.apache.seatunnel.engine.e2e.pendingrestore;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

/**
 * Writer of {@link PendingRestoreProbeSink}.
 *
 * <p>It applies a small amount of backpressure (1 ms per row) so an unbounded {@code FakeSource}
 * cannot drain the job during the test, keeps the consumed-row counter as its checkpoint state and
 * reports every snapshot to {@link PendingRestoreProbe}. The counter is what makes the savepoint
 * state observable: a writer re-created from the savepoint starts at the rows it already consumed,
 * while a writer created by a from-scratch redeployment starts at zero.
 */
@Slf4j
public class PendingRestoreProbeSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Long> {

    /** Bound on the writer's throughput so the job stays alive for the whole test. */
    private static final long ROW_INTERVAL_MILLIS = 1L;

    private final PendingRestoreProbe.Recorder recorder;
    private final int subtaskIndex;
    private long rows;

    public PendingRestoreProbeSinkWriter(
            SinkWriter.Context context, String probeKey, long restoredRows) {
        this.recorder = PendingRestoreProbe.recorder(probeKey);
        this.subtaskIndex = context.getIndexOfSubtask();
        this.rows = restoredRows;
        log.warn(
                "Probe writer of subtask {} opened with {} restored rows",
                subtaskIndex,
                restoredRows);
    }

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        rows++;
        recorder.updateRows(rows);
        try {
            Thread.sleep(ROW_INTERVAL_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(
                    "Probe writer of subtask " + subtaskIndex + " was interrupted", e);
        }
    }

    @Override
    public List<Long> snapshotState(long checkpointId) {
        recorder.recordSnapshot(checkpointId, rows);
        return Collections.singletonList(rows);
    }

    @Override
    public void close() {}
}
