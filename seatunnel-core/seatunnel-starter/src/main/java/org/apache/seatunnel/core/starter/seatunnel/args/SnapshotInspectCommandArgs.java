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

package org.apache.seatunnel.core.starter.seatunnel.args;

import org.apache.seatunnel.core.starter.command.Command;
import org.apache.seatunnel.core.starter.command.CommandArgs;
import org.apache.seatunnel.core.starter.seatunnel.command.SnapshotInspectCommand;

import com.beust.jcommander.Parameter;
import com.beust.jcommander.ParameterException;
import lombok.Data;
import lombok.EqualsAndHashCode;

import java.util.ArrayList;
import java.util.List;

/**
 * Arguments of the {@code snapshot inspect} tool.
 *
 * <p>Usage: {@code seatunnel-snapshot.sh snapshot inspect --file <snapshot> [--output <text>]}
 *
 * <p>The operation is a positional argument so the tool reads like the other SeaTunnel launchers:
 * {@code inspect} is the only operation today, and a leading {@code snapshot} word is optional.
 */
@EqualsAndHashCode(callSuper = true)
@Data
public class SnapshotInspectCommandArgs extends CommandArgs {

    /** Optional operation words, for example {@code snapshot inspect}. */
    @Parameter(description = "[snapshot] inspect")
    private List<String> parameters = new ArrayList<>();

    @Parameter(
            names = {"-f", "--file"},
            description = "Snapshot file taken from a controller's metadata directory")
    private String snapshotFile;

    @Parameter(
            names = {"-o", "--output"},
            description = "Write the dump to this file instead of standard output")
    private String outputPath;

    @Override
    public Command<?> buildCommand() {
        return new SnapshotInspectCommand(this);
    }

    /**
     * Returns the requested operation, dropping an optional leading {@code snapshot} word.
     *
     * @return {@code inspect}
     */
    public String getOperation() {
        List<String> words = new ArrayList<>(parameters);
        if (!words.isEmpty() && "snapshot".equalsIgnoreCase(words.get(0))) {
            words.remove(0);
        }
        return words.isEmpty() ? "inspect" : words.get(0);
    }

    /**
     * Rejects argument combinations the tool cannot run.
     *
     * <p>Called by {@code CommandLineUtils.parse} so a bad invocation prints the usage instead of
     * reading a file path that was never given.
     */
    public void validateCommandOptions() {
        List<String> words = new ArrayList<>(parameters);
        if (!words.isEmpty() && "snapshot".equalsIgnoreCase(words.get(0))) {
            words.remove(0);
        }
        if (words.size() > 1) {
            throw new ParameterException(
                    "unexpected arguments "
                            + words.subList(1, words.size())
                            + ", supported: [inspect]");
        }
        String operation = words.isEmpty() ? "inspect" : words.get(0);
        if (!"inspect".equalsIgnoreCase(operation)) {
            throw new ParameterException(
                    "unsupported command '" + operation + "', supported: [inspect]");
        }
        if (snapshotFile == null || snapshotFile.trim().isEmpty()) {
            throw new ParameterException("--file is required for snapshot inspect");
        }
    }
}
