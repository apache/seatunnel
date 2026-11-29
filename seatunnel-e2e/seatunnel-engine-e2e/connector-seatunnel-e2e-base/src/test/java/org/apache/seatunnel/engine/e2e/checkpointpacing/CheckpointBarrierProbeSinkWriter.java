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

package org.apache.seatunnel.engine.e2e.checkpointpacing;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import lombok.extern.slf4j.Slf4j;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Writer of {@link CheckpointBarrierProbeSink}.
 *
 * <p>Rows are appended to a file that is unique per writer instance, and every barrier that reaches
 * {@code snapshotState} is recorded in {@link CheckpointBarrierRecorder} with the wall-clock time
 * of its arrival. {@code prepareCommit()} runs before {@code snapshotState}, so the row count of
 * this writer also proves the task was receiving data between barriers.
 *
 * <p>{@code snapshotState} can also be held for a configured number of milliseconds before it
 * returns. The return of {@code snapshotState} is what lets the task acknowledge the barrier, and
 * the coordinator stamps a checkpoint's completed timestamp only on the final acknowledgement, so a
 * hold moves the completion away from the trigger by a known delay. The pacing E2E needs that
 * separation to distinguish a gate anchored on the previous completion from one anchored on the
 * previous trigger.
 */
@Slf4j
public class CheckpointBarrierProbeSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Void> {

    private final String probeKey;

    /** Output file of this writer instance; opened lazily on the first row. */
    private final Path outputFile;

    /** Milliseconds to hold every {@code snapshotState} before acknowledging the barrier. */
    private final long snapshotHoldMillis;

    private BufferedWriter fileWriter;

    private long writtenRows;

    public CheckpointBarrierProbeSinkWriter(
            SinkWriter.Context context,
            String probeKey,
            String outputPath,
            long snapshotHoldMillis) {
        this.probeKey = probeKey;
        this.snapshotHoldMillis = snapshotHoldMillis;
        this.outputFile =
                Paths.get(
                        outputPath,
                        String.format(
                                "probe-sink-%d-%s.txt",
                                context.getIndexOfSubtask(),
                                UUID.randomUUID().toString().replace("-", "")));
    }

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        if (fileWriter == null) {
            Files.createDirectories(outputFile.getParent());
            fileWriter = Files.newBufferedWriter(outputFile, StandardCharsets.UTF_8);
        }
        fileWriter.write(
                Arrays.stream(element.getFields())
                        .map(String::valueOf)
                        .collect(Collectors.joining("\t")));
        fileWriter.newLine();
        writtenRows++;
    }

    @Override
    public Optional<Void> prepareCommit() {
        if (fileWriter != null) {
            try {
                fileWriter.flush();
            } catch (IOException e) {
                throw new UncheckedIOException("Flush of " + outputFile + " failed", e);
            }
        }
        return Optional.empty();
    }

    /**
     * Records the barrier arrival and then holds the acknowledgement for the configured delay.
     *
     * <p>The arrival is recorded first, so it stays the moment the barrier crossed the task. The
     * hold happens afterwards and delays the task acknowledgement, which is when the coordinator
     * stamps the checkpoint's completed timestamp.
     */
    @Override
    public List<Void> snapshotState(long checkpointId) throws IOException {
        CheckpointBarrierRecorder.record(probeKey, checkpointId);
        // WARN on purpose: the module's test logging keeps the root logger at WARN.
        log.warn(
                "Writer {} recorded checkpoint barrier {} after {} rows",
                outputFile.getFileName(),
                checkpointId,
                writtenRows);
        holdSnapshot(checkpointId);
        return Collections.emptyList();
    }

    private void holdSnapshot(long checkpointId) {
        if (snapshotHoldMillis <= 0) {
            return;
        }
        try {
            Thread.sleep(snapshotHoldMillis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Interrupted while holding checkpoint " + checkpointId, e);
        }
    }

    @Override
    public void close() throws IOException {
        if (fileWriter != null) {
            fileWriter.close();
            fileWriter = null;
        }
    }
}
