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

package org.apache.seatunnel.engine.e2e.jobisolation;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.engine.server.task.record.Barrier;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * Test-only sink writer that records the engine's checkpoint lifecycle into a probe file and can
 * inject exactly one checkpoint snapshot failure.
 *
 * <p>Every event is appended to {@code probe_file}, so the assertions of {@code
 * JobCheckpointIsolationIT} observe the real engine path (coordinator trigger -&gt; barrier -&gt;
 * {@code snapshotState}) instead of an engine-internal counter. When {@code fail_marker} exists,
 * the first {@code snapshotState} call deletes the marker and throws, which is the ordinary
 * task-side checkpoint failure the coordinator reports through {@code CheckpointErrorReport}.
 */
public class CheckpointIsolationProbeSinkWriter
        implements SinkWriter<SeaTunnelRow, String, Integer> {

    private final Path probeFile;
    private final Path failMarker;

    /**
     * Identity of this writer instance inside the probe file ({@code 1} for the initially deployed
     * writer, {@code 2} for the writer re-created through {@code restoreWriter}, ...). It lets the
     * test attribute a {@code CLOSE} event to the writer instance that really produced it instead
     * of accepting a close event left over by an earlier phase.
     */
    private final long writerId;

    // A bounded sample lets the batch test verify the actual committed row IDs.
    private final List<Object> firstRows = new ArrayList<>();
    private int rowCount;
    private int previousSnapshotRows;
    private boolean closed;

    public CheckpointIsolationProbeSinkWriter(
            Path probeFile, Path failMarker, SinkWriter.Context context) {
        this.probeFile = probeFile;
        this.failMarker = failMarker;
        this.writerId =
                context.getNumberOfParallelSubtasks() > 1
                        ? context.getIndexOfSubtask() + 1L
                        : CheckpointIsolationProbeLog.read(probeFile).stream()
                                        .filter(
                                                event ->
                                                        event.is(
                                                                CheckpointIsolationProbeLog.WRITER))
                                        .count()
                                + 1L;
        CheckpointIsolationProbeLog.append(
                probeFile,
                CheckpointIsolationProbeLog.WRITER,
                -1L,
                "writer="
                        + writerId
                        + " rows=0 pid="
                        + ProcessHandle.current().pid()
                        + " heap="
                        + Runtime.getRuntime().maxMemory());
    }

    @Override
    public void write(SeaTunnelRow element) {
        if (rowCount < 30) {
            firstRows.add(element.getField(0));
        }
        rowCount++;
    }

    @Override
    public Optional<String> prepareCommit(long checkpointId) {
        return checkpointId == Barrier.PREPARE_CLOSE_BARRIER_ID
                ? Optional.of("writer=" + writerId + " rows=" + rowCount + " ids=" + firstRows)
                : Optional.empty();
    }

    @Override
    public Optional<String> prepareCommit() {
        return Optional.empty();
    }

    @Override
    public void abortPrepare() {}

    /**
     * Records the checkpoint id the engine just drove into this writer and, when the fault is
     * armed, fails that one checkpoint.
     *
     * @param checkpointId id allocated by the pipeline's checkpoint coordinator
     * @return this writer's state, i.e. the number of rows it has consumed
     */
    @Override
    public List<Integer> snapshotState(long checkpointId) throws IOException {
        CheckpointIsolationProbeLog.append(
                probeFile,
                CheckpointIsolationProbeLog.SNAPSHOT,
                checkpointId,
                "writer=" + writerId + " rows=" + rowCount);
        // Only interrupt a snapshot whose state differs from the previous one.
        int previous = previousSnapshotRows;
        previousSnapshotRows = rowCount;
        if (previous > 0
                && rowCount > previous
                && Files.exists(CheckpointIsolationProbeLog.pauseMarker(probeFile, writerId))) {
            CheckpointIsolationProbeLog.append(
                    probeFile,
                    CheckpointIsolationProbeLog.PAUSED,
                    checkpointId,
                    "writer="
                            + writerId
                            + " pid="
                            + ProcessHandle.current().pid()
                            + " rows="
                            + rowCount);
            // The test terminates this JVM while the snapshot is still unacknowledged.
            try {
                Thread.sleep(30000);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException(interrupted);
            }
            throw new IOException("Test did not terminate the paused job process");
        }
        if (failMarker != null && Files.deleteIfExists(failMarker)) {
            CheckpointIsolationProbeLog.append(
                    probeFile,
                    CheckpointIsolationProbeLog.FAIL,
                    checkpointId,
                    "writer=" + writerId + " injected snapshot failure");
            throw new IOException(
                    "injected checkpoint snapshot failure for checkpoint " + checkpointId);
        }
        return Collections.singletonList(rowCount);
    }

    /**
     * Restores the row counter from the state of the last completed checkpoint and, for the faulty
     * job, parks the restored task group for a bounded time so the neighbour job can be observed
     * while this pipeline is still restoring.
     *
     * @param states states handed over through {@code SeaTunnelSink#restoreWriter}
     * @param restoreGateMillis how long the restored writer should stay inside the restore
     */
    void restored(List<Integer> states, long restoreGateMillis) throws InterruptedException {
        int restoredRowCount = 0;
        for (Integer state : states) {
            if (state != null) {
                restoredRowCount += state;
            }
        }
        rowCount = restoredRowCount;
        CheckpointIsolationProbeLog.append(
                probeFile,
                CheckpointIsolationProbeLog.RESTORE,
                -1L,
                "writer=" + writerId + " states=" + states.size() + " rows=" + restoredRowCount);
        if (restoreGateMillis > 0L) {
            Thread.sleep(restoreGateMillis);
        }
        CheckpointIsolationProbeLog.append(
                probeFile,
                CheckpointIsolationProbeLog.RESTORED,
                -1L,
                "writer=" + writerId + " rows=" + rowCount);
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        CheckpointIsolationProbeLog.append(
                probeFile,
                CheckpointIsolationProbeLog.CLOSE,
                -1L,
                "writer=" + writerId + " rows=" + rowCount);
    }
}
