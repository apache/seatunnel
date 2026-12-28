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
import org.apache.seatunnel.core.starter.seatunnel.args.MetadataToolCommandArgs;
import org.apache.seatunnel.engine.cluster.metadata.MetadataDirectoryFormat;
import org.apache.seatunnel.engine.cluster.metadata.MetadataSnapshotDump;
import org.apache.seatunnel.engine.cluster.raft.QuorumStatus;
import org.apache.seatunnel.engine.cluster.raft.RatisMetadataClient;
import org.apache.seatunnel.engine.common.config.cluster.ControllerVoter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.UUID;

/**
 * Operator entry point for controller metadata.
 *
 * <p>{@code inspect} renders a metadata snapshot as stable text without starting a cluster. {@code
 * format} initializes a controller metadata directory and records the cluster identity, which a
 * later start verifies, so a directory left over from another cluster is refused instead of reused.
 * {@code quorum status} reads the live leader, term and replica positions, and {@code quorum
 * controller add|remove} changes the voter list through a committed configuration.
 */
public class MetadataToolCommand implements Command<MetadataToolCommandArgs> {

    private final MetadataToolCommandArgs args;

    public MetadataToolCommand(MetadataToolCommandArgs args) {
        this.args = args;
    }

    @Override
    public void execute() throws CommandExecuteException {
        String operation = args.getOperation();
        if ("format".equalsIgnoreCase(operation)) {
            format();
        } else if ("quorum-status".equalsIgnoreCase(operation)) {
            quorumStatus();
        } else if ("quorum-controller-add".equalsIgnoreCase(operation)) {
            changeController(true);
        } else if ("quorum-controller-remove".equalsIgnoreCase(operation)) {
            changeController(false);
        } else {
            inspect();
        }
    }

    /** Reads the live quorum view through the controllers. */
    private void quorumStatus() throws CommandExecuteException {
        try (RatisMetadataClient client = openQuorumClient()) {
            writeOrPrint(describe(client.readStatus()));
        } catch (RuntimeException e) {
            throw new CommandExecuteException(
                    "Failed to read the quorum status from " + args.getVoters(), e);
        }
    }

    /**
     * Adds or removes one controller through a committed configuration change.
     *
     * <p>Adding requires the new controller to be running already; removing takes effect once the
     * leader commits the smaller configuration, after which the removed process should be stopped.
     */
    private void changeController(boolean add) throws CommandExecuteException {
        String target = args.getController().trim();
        String action = add ? "add" : "remove";
        try (RatisMetadataClient client = openQuorumClient()) {
            QuorumStatus status;
            if (add) {
                ControllerVoter voter = ControllerVoter.parse(target);
                status = client.addPeer(voter.getId(), voter.address());
            } else {
                String id = target.contains("@") ? ControllerVoter.parse(target).getId() : target;
                status = client.removePeer(id);
            }
            writeOrPrint(describe(status));
        } catch (RuntimeException e) {
            throw new CommandExecuteException(
                    "Failed to " + action + " controller '" + target + "'", e);
        }
    }

    private RatisMetadataClient openQuorumClient() throws CommandExecuteException {
        String clusterId = args.getClusterId();
        if (clusterId == null || clusterId.trim().isEmpty()) {
            Path directory = Paths.get(args.getMetadataDirectory());
            clusterId =
                    MetadataDirectoryFormat.readClusterId(directory)
                            .orElseThrow(
                                    () ->
                                            new CommandExecuteException(
                                                    "Metadata directory "
                                                            + directory.toAbsolutePath()
                                                            + " is not initialized; pass "
                                                            + "--cluster-id or run format first"));
        }
        RatisMetadataClient.Builder builder = RatisMetadataClient.newBuilder();
        try {
            builder.setGroupId(UUID.fromString(clusterId.trim()));
        } catch (IllegalArgumentException e) {
            throw new CommandExecuteException("Cluster id '" + clusterId + "' is not a UUID", e);
        }
        List<String> voters = args.getVoters();
        for (String voter : voters) {
            ControllerVoter parsed = ControllerVoter.parse(voter);
            builder.addPeer(parsed.getId(), parsed.address());
        }
        return builder.build();
    }

    private static String describe(QuorumStatus status) {
        StringBuilder text = new StringBuilder();
        text.append("leader: ")
                .append(status.getLeaderId().orElse("none"))
                .append('\n')
                .append("term: ")
                .append(status.getTerm())
                .append('\n')
                .append("replicas:\n");
        for (QuorumStatus.Replica replica : status.getReplicas()) {
            text.append("  ")
                    .append(replica.getId())
                    .append(' ')
                    .append(replica.getAddress())
                    .append(' ')
                    .append(replica.getRole())
                    .append(" commit=")
                    .append(replica.getCommitIndex())
                    .append(" lag=")
                    .append(replica.getLag())
                    .append('\n');
        }
        return text.toString();
    }

    /** Records the cluster identity in a controller metadata directory. */
    private void format() throws CommandExecuteException {
        Path directory = Paths.get(args.getMetadataDirectory());
        String clusterId;
        try {
            clusterId =
                    MetadataDirectoryFormat.initialize(
                            directory, args.getClusterName(), args.getClusterId());
        } catch (RuntimeException e) {
            throw new CommandExecuteException(
                    "Failed to initialize metadata directory " + directory.toAbsolutePath(), e);
        }
        String message =
                "Metadata directory "
                        + directory.toAbsolutePath()
                        + " belongs to cluster '"
                        + args.getClusterName()
                        + "' with cluster id "
                        + clusterId
                        + '\n';
        writeOrPrint(message);
    }

    /** Renders a snapshot file as stable text. */
    private void inspect() throws CommandExecuteException {
        Path snapshotFile = Paths.get(args.getSnapshotFile());
        byte[] payload;
        try {
            payload = Files.readAllBytes(snapshotFile);
        } catch (IOException e) {
            throw new CommandExecuteException(
                    "Failed to read metadata snapshot " + snapshotFile.toAbsolutePath(), e);
        }

        String dump;
        try {
            dump = MetadataSnapshotDump.describe(payload);
        } catch (RuntimeException e) {
            throw new CommandExecuteException(
                    "File " + snapshotFile.toAbsolutePath() + " is not a metadata snapshot", e);
        }
        writeOrPrint(dump);
    }

    private void writeOrPrint(String content) throws CommandExecuteException {
        if (args.getOutputPath() == null) {
            System.out.print(content);
            return;
        }
        Path output = Paths.get(args.getOutputPath());
        try {
            Files.write(output, content.getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new CommandExecuteException("Failed to write " + output.toAbsolutePath(), e);
        }
    }
}
