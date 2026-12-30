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

package org.apache.seatunnel.engine.e2e.crashrestart;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

/**
 * The writer of the probe sink. It counts the rows it consumed, sleeps briefly per row so the
 * pipeline is still consuming rows while the test drives the cluster lifecycle, and publishes both
 * its creation and every {@code snapshotState} call to the {@link AutoResumeProbe} recorder.
 */
@Slf4j
public class AutoResumeProbeSinkWriter
        extends AbstractSinkWriter<SeaTunnelRow, AutoResumeProbeSink.WriterState> {

    /** Bound on the writer's throughput so rows are still flowing across the whole test. */
    private static final long ROW_INTERVAL_MILLIS = 2L;

    private final AutoResumeProbe.Recorder recorder;
    private final int generation;
    private final int subtaskIndex;
    private long rows;

    public AutoResumeProbeSinkWriter(
            SinkWriter.Context context,
            String probeKey,
            int generation,
            long restoredCheckpointId,
            long restoredRows) {
        this.recorder = AutoResumeProbe.recorder(probeKey);
        this.generation = generation;
        this.subtaskIndex = context.getIndexOfSubtask();
        this.rows = restoredRows;
        recorder.recordOpen(generation, restoredCheckpointId, restoredRows);
        log.warn(
                "Probe writer generation {} of subtask {} opened from checkpoint {} with {} rows",
                generation,
                subtaskIndex,
                restoredCheckpointId,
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
                    "Probe writer generation "
                            + generation
                            + " of subtask "
                            + subtaskIndex
                            + " was interrupted",
                    e);
        }
    }

    @Override
    public List<AutoResumeProbeSink.WriterState> snapshotState(long checkpointId) {
        recorder.recordSnapshot(generation, checkpointId, rows);
        return Collections.singletonList(new AutoResumeProbeSink.WriterState(checkpointId, rows));
    }

    @Override
    public void close() {}
}
