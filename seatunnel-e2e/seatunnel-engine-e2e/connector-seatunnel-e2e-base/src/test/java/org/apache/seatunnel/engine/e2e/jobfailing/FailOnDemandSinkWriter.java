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

package org.apache.seatunnel.engine.e2e.jobfailing;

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
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Writer of {@link FailOnDemandSink}.
 *
 * <p>Every row is appended to a file unique per writer instance, so the test can tell a writer that
 * kept consuming the source apart from a writer that was re-created by a restore. The writer throws
 * the moment the test arms the gate, which turns the pipeline FAILING through the ordinary
 * task-failure path instead of a checkpoint or close-handshake error.
 */
@Slf4j
public class FailOnDemandSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Void> {

    /** Message the test expects to find in the failure that ended the job. */
    public static final String FAILURE_MESSAGE = "fail-on-demand sink rejected the row";

    private final String failKey;

    /** Output file of this writer instance; opened lazily on the first row. */
    private final Path outputFile;

    private BufferedWriter fileWriter;

    private long writtenRows;

    public FailOnDemandSinkWriter(SinkWriter.Context context, String failKey, String outputPath) {
        this.failKey = failKey;
        this.outputFile =
                Paths.get(
                        outputPath,
                        String.format(
                                "fail-sink-%d-%s.txt",
                                context.getIndexOfSubtask(),
                                UUID.randomUUID().toString().replace("-", "")));
        FailOnDemandGate.writerCreated(failKey);
    }

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        if (FailOnDemandGate.shouldFail(failKey)) {
            // WARN on purpose: the module's test logging keeps the root logger at WARN.
            log.warn(
                    "Writer {} rejects its next row on key {} after writing {} rows",
                    outputFile.getFileName(),
                    failKey,
                    writtenRows);
            throw new IllegalStateException(FAILURE_MESSAGE);
        }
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
        FailOnDemandGate.rowWritten(failKey);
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

    @Override
    public void close() throws IOException {
        if (fileWriter != null) {
            fileWriter.close();
            fileWriter = null;
        }
        FailOnDemandGate.writerClosed(failKey);
        // WARN on purpose: the module's test logging keeps the root logger at WARN.
        log.warn(
                "Writer {} closed on key {} after writing {} rows",
                outputFile.getFileName(),
                failKey,
                writtenRows);
    }
}
