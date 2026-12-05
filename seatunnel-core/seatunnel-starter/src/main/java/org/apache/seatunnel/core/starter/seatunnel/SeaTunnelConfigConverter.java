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
import org.apache.seatunnel.core.starter.seatunnel.args.ClusterConfigConvertCommandArgs;
import org.apache.seatunnel.core.starter.utils.CommandLineUtils;

/**
 * Entry point for the Hazelcast-to-quorum configuration converter.
 *
 * <p>Reads the cluster name and the explicit tcp-ip member list from a {@code hazelcast*.yaml} and
 * prints the {@code seatunnel.engine.cluster} section to paste into {@code seatunnel.yaml}.
 *
 * <p>Usage: {@code seatunnel-config-convert.sh --input hazelcast.yaml --metadata-dir /data/meta
 * [--controller-port 5803] [--output seatunnel-cluster.yaml]}
 */
public class SeaTunnelConfigConverter {
    private static final String SHELL_NAME = "seatunnel-config-convert.sh";
    private static final int HELP_EXIT_CODE = 0;

    public static void main(String[] args) {
        ClusterConfigConvertCommandArgs commandArgs =
                CommandLineUtils.parse(
                        args,
                        new ClusterConfigConvertCommandArgs(),
                        SHELL_NAME,
                        true,
                        ClusterConfigConvertCommandArgs::validateCommandOptions,
                        HELP_EXIT_CODE);
        try {
            SeaTunnel.run(commandArgs.buildCommand());
        } catch (CommandException e) {
            System.err.println("Configuration conversion failed: " + e.getMessage());
            System.exit(1);
        }
    }
}
