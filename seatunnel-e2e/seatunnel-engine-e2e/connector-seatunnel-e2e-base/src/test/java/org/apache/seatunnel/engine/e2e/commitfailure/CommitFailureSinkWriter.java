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

package org.apache.seatunnel.engine.e2e.commitfailure;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * Writer of {@link CommitFailureSink}.
 *
 * <p>It counts the rows it consumed and exposes that counter both as its checkpoint state and as
 * the commit info of the barrier. The commit info is therefore the row counter of the checkpoint it
 * belongs to, which lets the test correlate the commit that the aggregated committer was asked to
 * perform with the checkpoint whose state the restored writer and committer were handed back. A
 * small per-row sleep keeps the streaming fixture alive long enough for several checkpoints.
 */
@Slf4j
public class CommitFailureSinkWriter implements SinkWriter<SeaTunnelRow, String, Long> {

    /** Bound on the writer's throughput so a FakeSource cannot drain its input within the test. */
    private static final long ROW_INTERVAL_MILLIS = 1L;

    private final CommitFailureProbe.Recorder recorder;

    private long rows;

    public CommitFailureSinkWriter(CommitFailureProbe.Recorder recorder, long restoredRows) {
        this.recorder = recorder;
        this.rows = restoredRows;
        log.warn("Commit-failure sink writer opened with {} restored rows", restoredRows);
    }

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        rows++;
        recorder.recordLiveRows(rows);
        try {
            Thread.sleep(ROW_INTERVAL_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Commit-failure sink writer was interrupted", e);
        }
    }

    /**
     * Prepares the commit info of the barrier: the current row counter.
     *
     * <p>The engine sends it to the aggregated committer task keyed by the barrier id, and commits
     * it only after the checkpoint became durable, so it is the exact row counter of the checkpoint
     * state that is snapshotted for the same barrier.
     *
     * @return the row counter of this barrier
     */
    @Override
    public Optional<String> prepareCommit() {
        return Optional.of(Long.toString(rows));
    }

    /**
     * Snapshots the consumed-row counter.
     *
     * @param checkpointId the checkpoint whose barrier is being processed
     * @return the writer state of that checkpoint
     */
    @Override
    public List<Long> snapshotState(long checkpointId) {
        recorder.recordSnapshot(checkpointId, rows);
        return Collections.singletonList(rows);
    }

    @Override
    public void abortPrepare() {}

    @Override
    public void close() {}
}
