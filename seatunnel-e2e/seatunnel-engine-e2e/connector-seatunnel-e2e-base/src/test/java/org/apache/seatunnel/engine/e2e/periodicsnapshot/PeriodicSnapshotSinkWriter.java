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

package org.apache.seatunnel.engine.e2e.periodicsnapshot;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

/**
 * Writer of {@link PeriodicSnapshotSink}.
 *
 * <p>It counts the rows it consumed and exposes that counter as its checkpoint state. When the test
 * arms the probe, exactly one call to {@link #snapshotState(long)} throws, which is the periodic
 * checkpoint failure under test: the barrier reached the writer, the checkpoint can no longer be
 * completed, and the engine has to fail the attempt and restore the pipeline from the last
 * completed checkpoint. A small per-row sleep keeps the streaming fixture alive long enough for
 * several checkpoints.
 */
@Slf4j
public class PeriodicSnapshotSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Long> {

    /** Bound on the writer's throughput so a FakeSource cannot drain its input within the test. */
    private static final long ROW_INTERVAL_MILLIS = 1L;

    private final PeriodicSnapshotProbe.Recorder recorder;

    private long rows;

    public PeriodicSnapshotSinkWriter(PeriodicSnapshotProbe.Recorder recorder, long restoredRows) {
        this.recorder = recorder;
        this.rows = restoredRows;
        log.warn("Periodic-snapshot sink writer opened with {} restored rows", restoredRows);
    }

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        rows++;
        recorder.recordLiveRows(rows);
        try {
            Thread.sleep(ROW_INTERVAL_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Periodic-snapshot sink writer was interrupted", e);
        }
    }

    /**
     * Snapshots the consumed-row counter, or rejects exactly one armed snapshot.
     *
     * <p>The rejection is a hard IOException from the barrier hand-off, so the engine cannot
     * publish the checkpoint and must drive the task through its failure/restore path.
     *
     * @param checkpointId the checkpoint whose barrier is being processed
     * @return the writer state of that checkpoint
     * @throws IOException when the test armed the one-shot snapshot failure
     */
    @Override
    public List<Long> snapshotState(long checkpointId) throws IOException {
        recorder.recordSnapshot(checkpointId, rows);
        if (recorder.markSnapshotFailureInjected()) {
            recorder.recordFailure(checkpointId, rows);
            log.warn(
                    "Periodic-snapshot sink writer rejecting checkpoint {} after {} rows",
                    checkpointId,
                    rows);
            throw new IOException(
                    PeriodicSnapshotProbe.SNAPSHOT_FAILURE_MESSAGE
                            + " at checkpoint "
                            + checkpointId
                            + " after "
                            + rows
                            + " rows");
        }
        return Collections.singletonList(rows);
    }

    @Override
    public void close() {}
}
