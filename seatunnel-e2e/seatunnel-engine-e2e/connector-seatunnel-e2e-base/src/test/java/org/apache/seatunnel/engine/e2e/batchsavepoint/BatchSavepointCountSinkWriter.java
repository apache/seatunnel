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

package org.apache.seatunnel.engine.e2e.batchsavepoint;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Writer of {@link BatchSavepointCountSink}.
 *
 * <p>Every writer instance owns one file and flushes each row, so the test can count the rows
 * written by the original job and by the restored job separately, and can watch the original job
 * progress while it is still running. The configured delay is applied after every row to keep the
 * BATCH job alive across the stop-with-savepoint window.
 */
public class BatchSavepointCountSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Void> {

    /** Output file of this writer instance; opened lazily on the first row. */
    private final Path outputFile;

    private final long writeDelayMillis;

    private BufferedWriter fileWriter;

    public BatchSavepointCountSinkWriter(
            SinkWriter.Context context, String outputPath, long writeDelayMillis) {
        this.outputFile =
                Paths.get(
                        outputPath,
                        String.format(
                                "savepoint-count-%d-%s.txt",
                                context.getIndexOfSubtask(),
                                UUID.randomUUID().toString().replace("-", "")));
        this.writeDelayMillis = writeDelayMillis;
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
        fileWriter.flush();
        if (writeDelayMillis > 0) {
            try {
                Thread.sleep(writeDelayMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while writing " + outputFile, e);
            }
        }
    }

    @Override
    public Optional<Void> prepareCommit() {
        flush();
        return Optional.empty();
    }

    @Override
    public void close() throws IOException {
        if (fileWriter != null) {
            fileWriter.close();
            fileWriter = null;
        }
    }

    private void flush() {
        if (fileWriter != null) {
            try {
                fileWriter.flush();
            } catch (IOException e) {
                throw new UncheckedIOException("Flush of " + outputFile + " failed", e);
            }
        }
    }
}
