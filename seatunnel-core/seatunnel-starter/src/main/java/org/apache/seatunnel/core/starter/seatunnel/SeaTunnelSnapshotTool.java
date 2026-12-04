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
import org.apache.seatunnel.core.starter.seatunnel.args.SnapshotInspectCommandArgs;
import org.apache.seatunnel.core.starter.utils.CommandLineUtils;

/**
 * Entry point for the metadata snapshot tool.
 *
 * <p>Reads a metadata snapshot from a controller's metadata directory (or a backup of one) and
 * prints it as stable text, without contacting a cluster.
 *
 * <p>Usage: {@code seatunnel-snapshot.sh snapshot inspect --file <snapshot> [--output <text>]}
 */
public class SeaTunnelSnapshotTool {
    private static final String SHELL_NAME = "seatunnel-snapshot.sh";
    private static final int HELP_EXIT_CODE = 0;

    public static void main(String[] args) {
        SnapshotInspectCommandArgs commandArgs =
                CommandLineUtils.parse(
                        args,
                        new SnapshotInspectCommandArgs(),
                        SHELL_NAME,
                        true,
                        SnapshotInspectCommandArgs::validateCommandOptions,
                        HELP_EXIT_CODE);
        try {
            SeaTunnel.run(commandArgs.buildCommand());
        } catch (CommandException e) {
            System.err.println("Snapshot command failed: " + e.getMessage());
            System.exit(1);
        }
    }
}
