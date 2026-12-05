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
import org.apache.seatunnel.core.starter.seatunnel.command.ClusterConfigConvertCommand;
import org.apache.seatunnel.engine.common.config.cluster.ClusterConfigConverter;

import com.beust.jcommander.Parameter;
import com.beust.jcommander.ParameterException;
import lombok.Data;
import lombok.EqualsAndHashCode;

/**
 * Arguments of the Hazelcast-to-quorum configuration converter.
 *
 * <p>Usage: {@code seatunnel-config-convert.sh --input hazelcast.yaml --metadata-dir /data/meta
 * [--controller-port 5803] [--output seatunnel-cluster.yaml]}
 */
@EqualsAndHashCode(callSuper = true)
@Data
public class ClusterConfigConvertCommandArgs extends CommandArgs {

    @Parameter(
            names = {"-i", "--input"},
            description = "Hazelcast configuration file to read the cluster name and members from")
    private String inputFile;

    @Parameter(
            names = {"-m", "--metadata-dir"},
            description = "Metadata directory written into the generated controller configuration")
    private String metadataDirectory;

    @Parameter(
            names = {"-p", "--controller-port"},
            description = "Raft transport port used for every controller voter")
    private int controllerPort = ClusterConfigConverter.DEFAULT_CONTROLLER_PORT;

    @Parameter(
            names = {"-o", "--output"},
            description = "Write the generated YAML to this file instead of standard output")
    private String outputPath;

    @Override
    public Command<?> buildCommand() {
        return new ClusterConfigConvertCommand(this);
    }

    /**
     * Rejects a conversion that cannot produce a working quorum configuration.
     *
     * <p>Called by {@code CommandLineUtils.parse} so a bad invocation prints the usage instead of
     * reading a configuration that was never given.
     */
    public void validateCommandOptions() {
        if (inputFile == null || inputFile.trim().isEmpty()) {
            throw new ParameterException("--input is required");
        }
        if (metadataDirectory == null || metadataDirectory.trim().isEmpty()) {
            throw new ParameterException("--metadata-dir is required");
        }
        if (controllerPort <= 0 || controllerPort > 65535) {
            throw new ParameterException(
                    "--controller-port must be in 1..65535, got " + controllerPort);
        }
    }
}
