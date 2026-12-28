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

import org.apache.seatunnel.core.starter.exception.CommandExecuteException;
import org.apache.seatunnel.core.starter.seatunnel.args.ClusterConfigConvertCommandArgs;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterConfigConvertCommandTest {

    private static final String TCP_IP_YAML =
            "hazelcast:\n"
                    + "  cluster-name: prod\n"
                    + "  network:\n"
                    + "    join:\n"
                    + "      tcp-ip:\n"
                    + "        enabled: true\n"
                    + "        member-list:\n"
                    + "          - host1\n"
                    + "          - host2:5701\n";

    @TempDir Path tempDir;

    @Test
    void writesTheQuorumSectionForATcpIpCluster() throws Exception {
        Path input = tempDir.resolve("hazelcast.yaml");
        Files.write(input, TCP_IP_YAML.getBytes(StandardCharsets.UTF_8));
        Path output = tempDir.resolve("cluster.yaml");

        ClusterConfigConvertCommandArgs args = new ClusterConfigConvertCommandArgs();
        args.setInputFile(input.toString());
        args.setMetadataDirectory("/data/seatunnel/metadata");
        args.setOutputPath(output.toString());
        new ClusterConfigConvertCommand(args).execute();

        String yaml = new String(Files.readAllBytes(output), StandardCharsets.UTF_8);
        assertTrue(yaml.contains("      backend: raft\n"));
        assertTrue(yaml.contains("      name: prod\n"));
        assertTrue(yaml.contains("          - \"1@host1:5803\"\n"));
        assertTrue(yaml.contains("          - \"2@host2:5803\"\n"));
        assertTrue(yaml.contains("        metadata-dir: /data/seatunnel/metadata\n"));
        assertEquals(yaml, new String(Files.readAllBytes(output), StandardCharsets.UTF_8));
    }

    @Test
    void explainsThatMulticastCannotBeTranslated() throws Exception {
        Path input = tempDir.resolve("hazelcast.yaml");
        Files.write(
                input,
                ("hazelcast:\n"
                                + "  cluster-name: prod\n"
                                + "  network:\n"
                                + "    join:\n"
                                + "      multicast:\n"
                                + "        enabled: true\n")
                        .getBytes(StandardCharsets.UTF_8));

        ClusterConfigConvertCommandArgs args = new ClusterConfigConvertCommandArgs();
        args.setInputFile(input.toString());
        args.setMetadataDirectory("/data/seatunnel/metadata");

        CommandExecuteException error =
                assertThrows(
                        CommandExecuteException.class,
                        () -> new ClusterConfigConvertCommand(args).execute());
        assertTrue(error.getMessage().contains("No tcp-ip members"));
        assertTrue(error.getMessage().contains("multicast"));
    }

    @Test
    void reportsAMissingInputFile() {
        ClusterConfigConvertCommandArgs args = new ClusterConfigConvertCommandArgs();
        args.setInputFile(tempDir.resolve("absent.yaml").toString());
        args.setMetadataDirectory("/data/seatunnel/metadata");

        CommandExecuteException error =
                assertThrows(
                        CommandExecuteException.class,
                        () -> new ClusterConfigConvertCommand(args).execute());
        assertTrue(error.getMessage().contains("does not exist"));
    }
}
