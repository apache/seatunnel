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
import org.apache.seatunnel.core.starter.seatunnel.args.SnapshotInspectCommandArgs;
import org.apache.seatunnel.engine.cluster.metadata.MetadataSnapshotDump;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Renders a metadata snapshot file as stable text.
 *
 * <p>This is the {@code snapshot inspect} operation: it decodes the same payload a controller
 * persists, so an operator can inspect a backup or a controller's on-disk snapshot without starting
 * a cluster. Files are read as-is; a file that is not a snapshot is reported as such rather than
 * silently dumped as bytes.
 */
public class SnapshotInspectCommand implements Command<SnapshotInspectCommandArgs> {

    private final SnapshotInspectCommandArgs args;

    public SnapshotInspectCommand(SnapshotInspectCommandArgs args) {
        this.args = args;
    }

    @Override
    public void execute() throws CommandExecuteException {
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

        if (args.getOutputPath() == null) {
            System.out.print(dump);
            return;
        }
        Path output = Paths.get(args.getOutputPath());
        try {
            Files.write(output, dump.getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new CommandExecuteException(
                    "Failed to write snapshot dump " + output.toAbsolutePath(), e);
        }
    }
}
