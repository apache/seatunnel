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
import org.apache.seatunnel.core.starter.seatunnel.command.MetadataToolCommand;

import com.beust.jcommander.Parameter;
import com.beust.jcommander.ParameterException;
import lombok.Data;
import lombok.EqualsAndHashCode;

import java.util.ArrayList;
import java.util.List;

/**
 * Arguments of the metadata tool.
 *
 * <p>Usage:
 *
 * <ul>
 *   <li>{@code seatunnel-metadata.sh inspect --file <snapshot> [--output <text>]}
 *   <li>{@code seatunnel-metadata.sh format --metadata-dir <dir> --cluster-name <name>
 *       [--cluster-id <uuid>]}
 * </ul>
 *
 * <p>The operation is a positional argument so the tool reads like the other SeaTunnel launchers; a
 * leading {@code metadata} word is optional.
 */
@EqualsAndHashCode(callSuper = true)
@Data
public class MetadataToolCommandArgs extends CommandArgs {

    /** Optional operation words, for example {@code metadata inspect}. */
    @Parameter(description = "[metadata] inspect|format")
    private List<String> parameters = new ArrayList<>();

    @Parameter(
            names = {"-f", "--file"},
            description = "Snapshot file taken from a controller's metadata directory (inspect)")
    private String snapshotFile;

    @Parameter(
            names = {"-o", "--output"},
            description = "Write the output to this file instead of standard output")
    private String outputPath;

    @Parameter(
            names = {"-d", "--metadata-dir"},
            description = "Controller metadata directory to initialize (format)")
    private String metadataDirectory;

    @Parameter(
            names = {"-n", "--cluster-name"},
            description = "Cluster name recorded in the metadata directory (format)")
    private String clusterName;

    @Parameter(
            names = {"-c", "--cluster-id"},
            description = "Cluster id shared by every controller (format); generated when omitted")
    private String clusterId;

    @Override
    public Command<?> buildCommand() {
        return new MetadataToolCommand(this);
    }

    /**
     * Returns the requested operation, dropping an optional leading {@code metadata} word.
     *
     * @return {@code inspect} or {@code format}
     */
    public String getOperation() {
        List<String> words = operationWords();
        return words.isEmpty() ? "inspect" : words.get(0);
    }

    /**
     * Rejects argument combinations the tool cannot run.
     *
     * <p>Called by {@code CommandLineUtils.parse} so a bad invocation prints the usage instead of
     * operating on a path that was never given.
     */
    public void validateCommandOptions() {
        List<String> words = operationWords();
        if (words.size() > 1) {
            throw new ParameterException(
                    "unexpected arguments "
                            + words.subList(1, words.size())
                            + ", supported: [inspect, format]");
        }
        String operation = words.isEmpty() ? "inspect" : words.get(0);
        if ("inspect".equalsIgnoreCase(operation)) {
            if (snapshotFile == null || snapshotFile.trim().isEmpty()) {
                throw new ParameterException("--file is required for inspect");
            }
        } else if ("format".equalsIgnoreCase(operation)) {
            if (metadataDirectory == null || metadataDirectory.trim().isEmpty()) {
                throw new ParameterException("--metadata-dir is required for format");
            }
            if (clusterName == null || clusterName.trim().isEmpty()) {
                throw new ParameterException("--cluster-name is required for format");
            }
        } else {
            throw new ParameterException(
                    "unsupported command '" + operation + "', supported: [inspect, format]");
        }
    }

    private List<String> operationWords() {
        List<String> words = new ArrayList<>(parameters);
        if (!words.isEmpty()
                && ("snapshot".equalsIgnoreCase(words.get(0))
                        || "metadata".equalsIgnoreCase(words.get(0)))) {
            words.remove(0);
        }
        return words;
    }
}
