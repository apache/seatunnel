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
import org.apache.seatunnel.core.starter.seatunnel.args.ClusterConfigConvertCommandArgs;
import org.apache.seatunnel.engine.common.config.cluster.ClusterConfig;
import org.apache.seatunnel.engine.common.config.cluster.ClusterConfigConverter;

import com.hazelcast.config.Config;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.config.YamlConfigBuilder;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;

/**
 * Converts an existing Hazelcast configuration into the quorum cluster section.
 *
 * <p>Only an explicit {@code tcp-ip} member list can be translated: it is the only join mechanism
 * that names every node, which is exactly what a controller voter list needs. Multicast, cloud
 * discovery and Kubernetes discovery name members at runtime, so the command says which mechanism
 * it found and asks the operator to list the controllers instead of inventing a voter list.
 */
public class ClusterConfigConvertCommand implements Command<ClusterConfigConvertCommandArgs> {

    private final ClusterConfigConvertCommandArgs args;

    public ClusterConfigConvertCommand(ClusterConfigConvertCommandArgs args) {
        this.args = args;
    }

    @Override
    public void execute() throws CommandExecuteException {
        File input = new File(args.getInputFile());
        if (!input.isFile()) {
            throw new CommandExecuteException(
                    "Hazelcast configuration " + input.getAbsolutePath() + " does not exist");
        }

        Config hazelcast;
        try {
            hazelcast = new YamlConfigBuilder(input.getAbsolutePath()).build();
        } catch (Exception e) {
            throw new CommandExecuteException(
                    "Failed to read Hazelcast configuration " + input.getAbsolutePath(), e);
        }

        JoinConfig join = hazelcast.getNetworkConfig().getJoin();
        List<String> members = new ArrayList<>();
        if (join.getTcpIpConfig().isEnabled()) {
            members.addAll(join.getTcpIpConfig().getMembers());
        }
        if (members.isEmpty()) {
            throw new CommandExecuteException(
                    "No tcp-ip members in "
                            + input.getAbsolutePath()
                            + "; found "
                            + describeJoin(join)
                            + ". Only an explicit tcp-ip member list can be translated, because a "
                            + "controller voter list names every node up front. List the controllers "
                            + "in tcp-ip and run the converter again, or write the voters by hand.");
        }

        ClusterConfig converted;
        try {
            converted =
                    ClusterConfigConverter.fromHazelcastCluster(
                            hazelcast.getClusterName(),
                            members,
                            args.getMetadataDirectory(),
                            args.getControllerPort());
        } catch (IllegalArgumentException e) {
            throw new CommandExecuteException("Cannot convert the Hazelcast configuration", e);
        }
        String yaml = ClusterConfigConverter.toYaml(converted);

        if (args.getOutputPath() == null) {
            System.out.print(yaml);
            return;
        }
        Path output = Paths.get(args.getOutputPath());
        try {
            Files.write(output, yaml.getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new CommandExecuteException(
                    "Failed to write converted configuration " + output.toAbsolutePath(), e);
        }
        System.err.println("Wrote quorum configuration to " + output.toAbsolutePath());
    }

    private static String describeJoin(JoinConfig join) {
        List<String> enabled = new ArrayList<>();
        if (join.getMulticastConfig().isEnabled()) {
            enabled.add("multicast");
        }
        if (join.getDiscoveryConfig().isEnabled()) {
            enabled.add("discovery");
        }
        return enabled.isEmpty() ? "no enabled join mechanism" : String.join(", ", enabled);
    }
}
