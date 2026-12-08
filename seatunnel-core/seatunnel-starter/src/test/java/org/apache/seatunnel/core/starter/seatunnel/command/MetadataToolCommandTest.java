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
import org.apache.seatunnel.core.starter.seatunnel.args.MetadataToolCommandArgs;
import org.apache.seatunnel.core.starter.utils.CommandLineUtils;
import org.apache.seatunnel.engine.cluster.metadata.MetadataCodec;
import org.apache.seatunnel.engine.cluster.metadata.MetadataDirectoryFormat;
import org.apache.seatunnel.engine.cluster.metadata.MetadataSnapshot;
import org.apache.seatunnel.engine.cluster.raft.RatisControlPlane;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.beust.jcommander.ParameterException;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetadataToolCommandTest {

    @TempDir Path tempDir;

    @Test
    void writesTheDumpOfAControllerSnapshot() throws Exception {
        Path snapshot = tempDir.resolve("snapshot");
        Files.write(snapshot, MetadataCodec.encodeSnapshot(MetadataSnapshot.empty()));
        Path output = tempDir.resolve("snapshot.txt");

        MetadataToolCommandArgs args = new MetadataToolCommandArgs();
        args.setParameters(Collections.singletonList("inspect"));
        args.setSnapshotFile(snapshot.toString());
        args.setOutputPath(output.toString());
        new MetadataToolCommand(args).execute();

        String dump = new String(Files.readAllBytes(output), StandardCharsets.UTF_8);
        assertTrue(dump.contains("feature level"));
        assertTrue(dump.contains("jobs: 0"));
        assertEquals(dump, new String(Files.readAllBytes(output), StandardCharsets.UTF_8));
    }

    @Test
    void rejectsAFileThatIsNotASnapshot() throws Exception {
        Path notASnapshot = tempDir.resolve("random.bin");
        Files.write(notASnapshot, new byte[] {1, 2, 3});

        MetadataToolCommandArgs args = new MetadataToolCommandArgs();
        args.setSnapshotFile(notASnapshot.toString());

        CommandExecuteException error =
                assertThrows(
                        CommandExecuteException.class,
                        () -> new MetadataToolCommand(args).execute());
        assertTrue(error.getMessage().contains("is not a metadata snapshot"));
    }

    @Test
    void reportsAMissingSnapshotFile() {
        MetadataToolCommandArgs args = new MetadataToolCommandArgs();
        args.setSnapshotFile(tempDir.resolve("absent").toString());

        CommandExecuteException error =
                assertThrows(
                        CommandExecuteException.class,
                        () -> new MetadataToolCommand(args).execute());
        assertTrue(error.getMessage().contains("Failed to read metadata snapshot"));
    }

    @Test
    void formatsAMetadataDirectoryForTheConfiguredCluster() {
        Path directory = tempDir.resolve("metadata");
        MetadataToolCommandArgs args = new MetadataToolCommandArgs();
        args.setParameters(Collections.singletonList("format"));
        args.setMetadataDirectory(directory.toString());
        args.setClusterName("prod");
        new MetadataToolCommand(args).execute();

        assertEquals("prod", MetadataDirectoryFormat.readClusterName(directory).orElse(null));
        assertTrue(MetadataDirectoryFormat.readClusterId(directory).isPresent());
    }

    @Test
    void formatsEveryControllerWithTheSameClusterId() {
        String clusterId = UUID.randomUUID().toString();
        Path first = tempDir.resolve("controller-1");
        Path second = tempDir.resolve("controller-2");
        for (Path directory : Arrays.asList(first, second)) {
            MetadataToolCommandArgs args = new MetadataToolCommandArgs();
            args.setParameters(Collections.singletonList("format"));
            args.setMetadataDirectory(directory.toString());
            args.setClusterName("prod");
            args.setClusterId(clusterId);
            new MetadataToolCommand(args).execute();

            assertEquals(clusterId, MetadataDirectoryFormat.readClusterId(directory).orElse(null));
        }
    }

    @Test
    void reportsTheLiveLeaderAndReplicaLagOfARunningQuorum() throws Exception {
        Path directory = tempDir.resolve("live");
        int port = freePort();
        Path output = tempDir.resolve("status.txt");

        try (RatisControlPlane plane =
                RatisControlPlane.newBuilder()
                        .setServerId("n1")
                        .setMetadataDirectory(directory.toFile())
                        .setClusterName("prod")
                        .addPeer("n1", "127.0.0.1:" + port)
                        .setLeaseExpiryIntervalMillis(100L)
                        .start()) {
            await(plane::isCoordinator, 30_000, "ready coordinator");

            MetadataToolCommandArgs args = new MetadataToolCommandArgs();
            args.setParameters(Arrays.asList("quorum", "status"));
            args.setVoters(Collections.singletonList("n1@127.0.0.1:" + port));
            args.setMetadataDirectory(directory.toString());
            args.setOutputPath(output.toString());
            new MetadataToolCommand(args).execute();

            String status = new String(Files.readAllBytes(output), StandardCharsets.UTF_8);
            assertTrue(status.contains("leader: n1"));
            assertTrue(status.contains("term: "));
            assertTrue(status.contains("n1 127.0.0.1:" + port + " LEADER commit="));
            assertTrue(status.contains("lag=0"));
        }
    }

    @Test
    void rejectsInvalidControllerChangesAgainstARunningQuorum() throws Exception {
        Path directory = tempDir.resolve("membership");
        int port = freePort();
        String address = "127.0.0.1:" + port;

        try (RatisControlPlane plane =
                RatisControlPlane.newBuilder()
                        .setServerId("n1")
                        .setMetadataDirectory(directory.toFile())
                        .setClusterName("prod")
                        .addPeer("n1", address)
                        .setLeaseExpiryIntervalMillis(100L)
                        .start()) {
            await(plane::isCoordinator, 30_000, "ready coordinator");

            MetadataToolCommandArgs removeUnknown = new MetadataToolCommandArgs();
            removeUnknown.setParameters(Arrays.asList("quorum", "controller", "remove"));
            removeUnknown.setVoters(Collections.singletonList("n1@" + address));
            removeUnknown.setMetadataDirectory(directory.toString());
            removeUnknown.setController("n9");
            CommandExecuteException removeError =
                    assertThrows(
                            CommandExecuteException.class,
                            () -> new MetadataToolCommand(removeUnknown).execute());
            assertTrue(removeError.getCause().getMessage().contains("is not a voter"));

            MetadataToolCommandArgs addExisting = new MetadataToolCommandArgs();
            addExisting.setParameters(Arrays.asList("quorum", "controller", "add"));
            addExisting.setVoters(Collections.singletonList("n1@" + address));
            addExisting.setMetadataDirectory(directory.toString());
            addExisting.setController("n1@127.0.0.1:" + freePort());
            CommandExecuteException addError =
                    assertThrows(
                            CommandExecuteException.class,
                            () -> new MetadataToolCommand(addExisting).execute());
            assertTrue(addError.getCause().getMessage().contains("is already a voter"));
        }
    }

    @Test
    void refusesToFormatADirectoryFromAnotherCluster() {
        Path directory = tempDir.resolve("metadata");
        MetadataDirectoryFormat.initialize(directory, "prod");

        MetadataToolCommandArgs args = new MetadataToolCommandArgs();
        args.setParameters(Collections.singletonList("format"));
        args.setMetadataDirectory(directory.toString());
        args.setClusterName("staging");

        CommandExecuteException error =
                assertThrows(
                        CommandExecuteException.class,
                        () -> new MetadataToolCommand(args).execute());
        assertTrue(error.getCause().getMessage().contains("belongs to cluster 'prod'"));
    }

    @Test
    void acceptsBothOperationsAndRejectsUnknownOnes() {
        MetadataToolCommandArgs bothWords = new MetadataToolCommandArgs();
        bothWords.setParameters(Arrays.asList("metadata", "inspect"));
        bothWords.setSnapshotFile("/tmp/snapshot");
        bothWords.validateCommandOptions();
        assertEquals("inspect", bothWords.getOperation());

        MetadataToolCommandArgs format = new MetadataToolCommandArgs();
        format.setParameters(Collections.singletonList("format"));
        format.setMetadataDirectory("/data/metadata");
        format.setClusterName("prod");
        format.validateCommandOptions();
        assertEquals("format", format.getOperation());

        MetadataToolCommandArgs otherOperation = new MetadataToolCommandArgs();
        otherOperation.setParameters(Collections.singletonList("dump"));
        otherOperation.setSnapshotFile("/tmp/snapshot");
        assertThrows(ParameterException.class, otherOperation::validateCommandOptions);

        MetadataToolCommandArgs missingFile = new MetadataToolCommandArgs();
        missingFile.setParameters(Collections.singletonList("inspect"));
        assertThrows(ParameterException.class, missingFile::validateCommandOptions);

        MetadataToolCommandArgs missingClusterName = new MetadataToolCommandArgs();
        missingClusterName.setParameters(Collections.singletonList("format"));
        missingClusterName.setMetadataDirectory("/data/metadata");
        assertThrows(ParameterException.class, missingClusterName::validateCommandOptions);

        MetadataToolCommandArgs missingController = new MetadataToolCommandArgs();
        missingController.setParameters(Arrays.asList("quorum", "controller", "add"));
        missingController.setVoters(Collections.singletonList("1@host1:5803"));
        missingController.setMetadataDirectory("/data/metadata");
        assertThrows(ParameterException.class, missingController::validateCommandOptions);

        MetadataToolCommandArgs unknownQuorumCommand = new MetadataToolCommandArgs();
        unknownQuorumCommand.setParameters(Arrays.asList("quorum", "controller", "replace"));
        unknownQuorumCommand.setVoters(Collections.singletonList("1@host1:5803"));
        unknownQuorumCommand.setMetadataDirectory("/data/metadata");
        assertThrows(ParameterException.class, unknownQuorumCommand::validateCommandOptions);
    }

    @Test
    void parsesTheOperationFromActualCommandLineArguments() {
        MetadataToolCommandArgs quorum =
                CommandLineUtils.parse(
                        new String[] {
                            "quorum",
                            "status",
                            "--voters",
                            "1@host1:5803",
                            "--metadata-dir",
                            "/data/metadata"
                        },
                        new MetadataToolCommandArgs(),
                        "seatunnel-metadata.sh",
                        false,
                        MetadataToolCommandArgs::validateCommandOptions);
        assertEquals("quorum-status", quorum.getOperation());

        MetadataToolCommandArgs add =
                CommandLineUtils.parse(
                        new String[] {
                            "quorum",
                            "controller",
                            "add",
                            "--voters",
                            "1@host1:5803",
                            "--controller",
                            "4@host4:5803",
                            "--metadata-dir",
                            "/data/metadata"
                        },
                        new MetadataToolCommandArgs(),
                        "seatunnel-metadata.sh",
                        false,
                        MetadataToolCommandArgs::validateCommandOptions);
        assertEquals("quorum-controller-add", add.getOperation());

        MetadataToolCommandArgs remove =
                CommandLineUtils.parse(
                        new String[] {
                            "quorum",
                            "controller",
                            "remove",
                            "--voters",
                            "1@host1:5803",
                            "--controller",
                            "4",
                            "--cluster-id",
                            UUID.randomUUID().toString()
                        },
                        new MetadataToolCommandArgs(),
                        "seatunnel-metadata.sh",
                        false,
                        MetadataToolCommandArgs::validateCommandOptions);
        assertEquals("quorum-controller-remove", remove.getOperation());

        MetadataToolCommandArgs format =
                CommandLineUtils.parse(
                        new String[] {
                            "format", "--metadata-dir", "/data/metadata", "--cluster-name", "prod"
                        },
                        new MetadataToolCommandArgs(),
                        "seatunnel-metadata.sh",
                        false,
                        MetadataToolCommandArgs::validateCommandOptions);
        assertEquals("format", format.getOperation());

        MetadataToolCommandArgs inspect =
                CommandLineUtils.parse(
                        new String[] {"inspect", "--file", "/tmp/snapshot"},
                        new MetadataToolCommandArgs(),
                        "seatunnel-metadata.sh",
                        false,
                        MetadataToolCommandArgs::validateCommandOptions);
        assertEquals("inspect", inspect.getOperation());
    }

    private static void await(BooleanSupplier condition, long timeoutMillis, String what) {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(100L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for " + what, e);
            }
        }
        throw new IllegalStateException("Timed out waiting for " + what);
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
