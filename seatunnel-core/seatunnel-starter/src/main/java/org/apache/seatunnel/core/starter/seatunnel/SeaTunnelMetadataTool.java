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

package org.apache.seatunnel.core.starter.seatunnel;

import org.apache.seatunnel.core.starter.SeaTunnel;
import org.apache.seatunnel.core.starter.exception.CommandException;
import org.apache.seatunnel.core.starter.seatunnel.args.MetadataToolCommandArgs;
import org.apache.seatunnel.core.starter.utils.CommandLineUtils;

/**
 * Entry point for the controller metadata tool.
 *
 * <p>Reads or initializes a controller metadata directory without contacting a cluster.
 *
 * <p>Usage:
 *
 * <ul>
 *   <li>{@code seatunnel-metadata.sh inspect --file <snapshot> [--output <text>]}
 *   <li>{@code seatunnel-metadata.sh format --metadata-dir <dir> --cluster-name <name>}
 *   <li>{@code seatunnel-metadata.sh quorum status --voters <id@host:port,...>}
 * </ul>
 *
 * <p>Unknown options are rejected: this tool has no engine arguments to pass through, and
 * JCommander hands unknown words to the unknown-option list instead of the positional operation
 * when unknown options are accepted.
 */
public class SeaTunnelMetadataTool {
    private static final String SHELL_NAME = "seatunnel-metadata.sh";
    private static final int HELP_EXIT_CODE = 0;

    public static void main(String[] args) {
        MetadataToolCommandArgs commandArgs =
                CommandLineUtils.parse(
                        args,
                        new MetadataToolCommandArgs(),
                        SHELL_NAME,
                        false,
                        MetadataToolCommandArgs::validateCommandOptions,
                        HELP_EXIT_CODE);
        try {
            SeaTunnel.run(commandArgs.buildCommand());
        } catch (CommandException e) {
            System.err.println("Metadata command failed: " + e.getMessage());
            System.exit(1);
        }
    }
}
