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
import org.apache.seatunnel.engine.common.config.cluster.ControllerVoter;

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
 *   <li>{@code seatunnel-metadata.sh quorum status --voters <id@host:port,...> --metadata-dir <dir>
 *       | --cluster-id <uuid>}
 *   <li>{@code seatunnel-metadata.sh quorum controller add --voters <id@host:port,...> --controller
 *       <id@host:port> --metadata-dir <dir> | --cluster-id <uuid>}
 *   <li>{@code seatunnel-metadata.sh quorum controller remove --voters <id@host:port,...>
 *       --controller <id> --metadata-dir <dir> | --cluster-id <uuid>}
 * </ul>
 *
 * <p>The operation is a positional argument so the tool reads like the other SeaTunnel launchers; a
 * leading {@code metadata} word is optional.
 */
@EqualsAndHashCode(callSuper = true)
@Data
public class MetadataToolCommandArgs extends CommandArgs {

    /** Optional operation words, for example {@code metadata inspect}. */
    @Parameter(
            description =
                    "[metadata] inspect|format|quorum status|quorum controller add|quorum controller remove")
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

    @Parameter(
            names = {"--voters"},
            description =
                    "Controllers to contact as id@host:port, comma separated (quorum status and "
                            + "controller changes)",
            splitter = com.beust.jcommander.converters.CommaParameterSplitter.class)
    private List<String> voters = new ArrayList<>();

    @Parameter(
            names = {"--controller"},
            description =
                    "Controller to change: id@host:port to add, id to remove (quorum controller "
                            + "add|remove)")
    private String controller;

    @Override
    public Command<?> buildCommand() {
        return new MetadataToolCommand(this);
    }

    /**
     * Returns the requested operation, dropping an optional leading {@code metadata} word.
     *
     * @return {@code inspect}, {@code format}, {@code quorum-status}, {@code quorum-controller-add}
     *     or {@code quorum-controller-remove}
     */
    public String getOperation() {
        List<String> words = operationWords();
        if (!words.isEmpty() && "quorum".equalsIgnoreCase(words.get(0))) {
            if (words.size() >= 3 && "controller".equalsIgnoreCase(words.get(1))) {
                if ("add".equalsIgnoreCase(words.get(2))) {
                    return "quorum-controller-add";
                }
                if ("remove".equalsIgnoreCase(words.get(2))) {
                    return "quorum-controller-remove";
                }
            }
            return "quorum-status";
        }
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
        boolean quorum = !words.isEmpty() && "quorum".equalsIgnoreCase(words.get(0));
        if (quorum) {
            boolean status = words.size() == 2 && "status".equalsIgnoreCase(words.get(1));
            boolean controllerChange =
                    words.size() == 3
                            && "controller".equalsIgnoreCase(words.get(1))
                            && ("add".equalsIgnoreCase(words.get(2))
                                    || "remove".equalsIgnoreCase(words.get(2)));
            if (!status && !controllerChange) {
                throw new ParameterException(
                        "unsupported quorum command "
                                + words
                                + ", supported: [quorum status, quorum controller add, "
                                + "quorum controller remove]");
            }
            if (voters == null || voters.isEmpty()) {
                throw new ParameterException(
                        "--voters is required for quorum status and controller changes");
            }
            for (String voter : voters) {
                try {
                    ControllerVoter.parse(voter);
                } catch (IllegalArgumentException e) {
                    throw new ParameterException(e.getMessage());
                }
            }
            boolean hasId = clusterId != null && !clusterId.trim().isEmpty();
            boolean hasDirectory = metadataDirectory != null && !metadataDirectory.trim().isEmpty();
            if (!hasId && !hasDirectory) {
                throw new ParameterException(
                        "--cluster-id or --metadata-dir is required for quorum commands");
            }
            if (controllerChange) {
                if (controller == null || controller.trim().isEmpty()) {
                    throw new ParameterException(
                            "--controller is required for quorum controller " + words.get(2));
                }
                if ("add".equalsIgnoreCase(words.get(2)) || controller.contains("@")) {
                    try {
                        ControllerVoter.parse(controller.trim());
                    } catch (IllegalArgumentException e) {
                        throw new ParameterException(e.getMessage());
                    }
                }
            }
            return;
        }
        if (words.size() > 1) {
            throw new ParameterException(
                    "unexpected arguments "
                            + words.subList(1, words.size())
                            + ", supported: [inspect, format, quorum status, "
                            + "quorum controller add, quorum controller remove]");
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
                    "unsupported command '"
                            + operation
                            + "', supported: [inspect, format, quorum status]");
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
