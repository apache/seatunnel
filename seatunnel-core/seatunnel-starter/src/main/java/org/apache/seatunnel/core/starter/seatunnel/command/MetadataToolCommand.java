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

package org.apache.seatunnel.core.starter.seatunnel.command;

import org.apache.seatunnel.core.starter.command.Command;
import org.apache.seatunnel.core.starter.exception.CommandExecuteException;
import org.apache.seatunnel.core.starter.seatunnel.args.MetadataToolCommandArgs;
import org.apache.seatunnel.engine.cluster.metadata.MetadataDirectoryFormat;
import org.apache.seatunnel.engine.cluster.metadata.MetadataSnapshotDump;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Operator entry point for controller metadata.
 *
 * <p>{@code inspect} renders a metadata snapshot as stable text without starting a cluster. {@code
 * format} initializes a controller metadata directory and records the cluster identity, which a
 * later start verifies, so a directory left over from another cluster is refused instead of reused.
 */
public class MetadataToolCommand implements Command<MetadataToolCommandArgs> {

    private final MetadataToolCommandArgs args;

    public MetadataToolCommand(MetadataToolCommandArgs args) {
        this.args = args;
    }

    @Override
    public void execute() throws CommandExecuteException {
        if ("format".equalsIgnoreCase(args.getOperation())) {
            format();
        } else {
            inspect();
        }
    }

    /** Records the cluster identity in a controller metadata directory. */
    private void format() throws CommandExecuteException {
        Path directory = Paths.get(args.getMetadataDirectory());
        String clusterId;
        try {
            clusterId =
                    MetadataDirectoryFormat.initialize(
                            directory, args.getClusterName(), args.getClusterId());
        } catch (RuntimeException e) {
            throw new CommandExecuteException(
                    "Failed to initialize metadata directory " + directory.toAbsolutePath(), e);
        }
        String message =
                "Metadata directory "
                        + directory.toAbsolutePath()
                        + " belongs to cluster '"
                        + args.getClusterName()
                        + "' with cluster id "
                        + clusterId
                        + '\n';
        writeOrPrint(message);
    }

    /** Renders a snapshot file as stable text. */
    private void inspect() throws CommandExecuteException {
        Path snapshotFile = Paths.get(args.getSnapshotFile());
        byte[] payload;
        try {
            payload = Files.readAllBytes(snapshotFile);
        } catch (IOException e) {
            throw new CommandExecuteException(
                    "Failed to read metadata snapshot " + snapshotFile.toAbsolutePath(), e);
        }

        String dump;
        try {
            dump = MetadataSnapshotDump.describe(payload);
        } catch (RuntimeException e) {
            throw new CommandExecuteException(
                    "File " + snapshotFile.toAbsolutePath() + " is not a metadata snapshot", e);
        }
        writeOrPrint(dump);
    }

    private void writeOrPrint(String content) throws CommandExecuteException {
        if (args.getOutputPath() == null) {
            System.out.print(content);
            return;
        }
        Path output = Paths.get(args.getOutputPath());
        try {
            Files.write(output, content.getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new CommandExecuteException("Failed to write " + output.toAbsolutePath(), e);
        }
    }
}
