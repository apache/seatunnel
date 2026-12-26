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

package org.apache.seatunnel.engine.e2e.restoresavepoint;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

/**
 * Writer of {@link RestoreSavepointProbeSink}.
 *
 * <p>It applies a small amount of backpressure (1 ms per row) so the streaming job stays alive for
 * the whole test, reports every checkpoint snapshot and every writer creation, and throws exactly
 * once when the test arms the failure. The failure is raised from {@code write()}, so the engine
 * sees a real task failure and has to drive the pipeline through its in-place restore path instead
 * of a graceful stop.
 */
@Slf4j
public class RestoreSavepointProbeSinkWriter
        extends AbstractSinkWriter<SeaTunnelRow, RestoreSavepointProbeSink.WriterState> {

    /** Bound on the writer's throughput so a FakeSource cannot drain its input within the test. */
    private static final long ROW_INTERVAL_MILLIS = 1L;

    private final RestoreSavepointProbe.Recorder recorder;
    private final int generation;
    private final int subtaskIndex;
    private long rows;

    public RestoreSavepointProbeSinkWriter(
            SinkWriter.Context context,
            String probeKey,
            int generation,
            long restoredCheckpointId,
            long restoredRows) {
        this.recorder = RestoreSavepointProbe.recorder(probeKey);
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
        if (recorder.markFailure(generation, rows)) {
            log.warn(
                    "Probe writer generation {} of subtask {} injecting the task failure after {}"
                            + " rows",
                    generation,
                    subtaskIndex,
                    rows);
            throw new RuntimeException(
                    "Injected task failure of SavepointAfterPipelineRestoreIT after "
                            + rows
                            + " rows");
        }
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
    public List<RestoreSavepointProbeSink.WriterState> snapshotState(long checkpointId) {
        recorder.recordSnapshot(generation, checkpointId, rows);
        return Collections.singletonList(
                new RestoreSavepointProbeSink.WriterState(checkpointId, rows));
    }

    @Override
    public void close() {}
}
