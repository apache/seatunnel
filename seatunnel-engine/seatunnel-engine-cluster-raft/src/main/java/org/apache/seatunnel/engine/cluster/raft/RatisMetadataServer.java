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

package org.apache.seatunnel.engine.cluster.raft;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.exception.ClusterException;
import org.apache.seatunnel.engine.cluster.metadata.MetadataDirectoryFormat;
import org.apache.seatunnel.engine.cluster.metadata.MetadataSnapshot;
import org.apache.seatunnel.engine.cluster.metadata.MetadataStateMachine;

import org.apache.ratis.RaftConfigKeys;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.rpc.SupportedRpcType;
import org.apache.ratis.server.DivisionInfo;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.storage.RaftStorage;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * One embedded Ratis controller: metadata log, state machine and gRPC transport.
 *
 * <p>A production cluster runs one instance per controller and lists all controller addresses as
 * peers. A single-node instance is the default installation form. The class intentionally exposes
 * only generation and readiness queries; business code talks to {@link MetadataStateMachine}
 * through the kernel interfaces, never to Ratis.
 */
@Experimental
public final class RatisMetadataServer implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(RatisMetadataServer.class);

    private final RaftServer server;
    private final RaftGroup group;
    private final String serverId;
    private final RatisMetadataStateMachine stateMachine;
    private final FileChannel lockChannel;
    private final FileLock directoryLock;
    private final AtomicBoolean closed = new AtomicBoolean();

    private RatisMetadataServer(
            RaftServer server,
            RaftGroup group,
            String serverId,
            RatisMetadataStateMachine sm,
            FileChannel lockChannel,
            FileLock directoryLock) {
        this.server = server;
        this.group = group;
        this.serverId = serverId;
        this.stateMachine = sm;
        this.lockChannel = lockChannel;
        this.directoryLock = directoryLock;
    }

    public static Builder newBuilder() {
        return new Builder();
    }

    public String getServerId() {
        return serverId;
    }

    public RaftGroupId getGroupId() {
        return group.getGroupId();
    }

    public RaftGroup getGroup() {
        return group;
    }

    public RatisMetadataStateMachine getStateMachine() {
        return stateMachine;
    }

    /** @return the local metadata image, valid for reads only while this node is a ready leader */
    public MetadataSnapshot snapshot() {
        return stateMachine.snapshot();
    }

    public boolean isLeader() {
        DivisionInfo info = divisionInfo();
        return info != null && info.isLeader();
    }

    public boolean isLeaderReady() {
        DivisionInfo info = divisionInfo();
        return info != null && info.isLeaderReady();
    }

    public long getCurrentTerm() {
        DivisionInfo info = divisionInfo();
        return info == null ? 0L : info.getCurrentTerm();
    }

    public long getLastAppliedIndex() {
        DivisionInfo info = divisionInfo();
        return info == null ? -1L : info.getLastAppliedIndex();
    }

    /** @return id of the current leader, or {@code null} when no leader is known */
    public String getLeaderId() {
        DivisionInfo info = divisionInfo();
        return info == null || info.getLeaderId() == null ? null : info.getLeaderId().toString();
    }

    /**
     * Forces a snapshot of the current metadata image.
     *
     * @return the log index covered by the snapshot
     * @throws IOException when the state machine has not applied an entry yet or writing fails
     */
    public long takeSnapshot() throws IOException {
        return stateMachine.takeSnapshot();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            server.close();
        } catch (IOException e) {
            LOG.warn("Failed to close Ratis metadata server {}", serverId, e);
        } finally {
            releaseDirectoryLock();
        }
    }

    private void releaseDirectoryLock() {
        try {
            if (directoryLock != null && directoryLock.isValid()) {
                directoryLock.release();
            }
        } catch (IOException e) {
            LOG.warn("Failed to release the metadata directory lock of {}", serverId, e);
        }
        try {
            if (lockChannel != null && lockChannel.isOpen()) {
                lockChannel.close();
            }
        } catch (IOException e) {
            LOG.warn("Failed to close the metadata directory lock file of {}", serverId, e);
        }
    }

    private DivisionInfo divisionInfo() {
        if (closed.get()) {
            return null;
        }
        try {
            RaftServer.Division division = server.getDivision(group.getGroupId());
            return division == null ? null : division.getInfo();
        } catch (IOException e) {
            return null;
        }
    }

    /** Builds and starts one embedded controller. */
    public static final class Builder {

        private String serverId;
        private File storageDirectory;
        private UUID groupId;
        private boolean groupIdExplicit;
        private final Map<String, String> peers = new LinkedHashMap<>();
        private RaftProperties properties = new RaftProperties();
        private boolean formatIfEmpty = true;
        private String clusterName;

        public Builder setServerId(String serverId) {
            this.serverId = serverId;
            return this;
        }

        public Builder setStorageDirectory(File storageDirectory) {
            this.storageDirectory = storageDirectory;
            return this;
        }

        /**
         * Sets the Raft group explicitly.
         *
         * <p>When unset and {@link #setClusterName} is used, the group id is the cluster id
         * recorded in the metadata directory, so a restarted controller rejoins the same group
         * instead of forming a new one under the same log.
         *
         * @param groupId group id
         */
        public Builder setGroupId(UUID groupId) {
            this.groupId = groupId;
            this.groupIdExplicit = true;
            return this;
        }

        public Builder addPeer(String peerId, String address) {
            peers.put(peerId, address);
            return this;
        }

        public Builder setProperties(RaftProperties properties) {
            this.properties = properties;
            return this;
        }

        /**
         * @param formatIfEmpty whether to format an empty storage directory; disable only for tests
         *     that deliberately start from a broken directory
         */
        public Builder setFormatIfEmpty(boolean formatIfEmpty) {
            this.formatIfEmpty = formatIfEmpty;
            return this;
        }

        /**
         * Records the cluster name in the metadata directory and verifies it on every start.
         *
         * <p>When set, a directory that belongs to another cluster is refused instead of being
         * reused. When unset, the directory is used as-is, which is what tests that do not care
         * about the marker rely on.
         *
         * @param clusterName configured cluster name
         */
        public Builder setClusterName(String clusterName) {
            this.clusterName = clusterName;
            return this;
        }

        /**
         * Starts the server and blocks until Ratis has created the storage and transport.
         *
         * @return the running controller
         * @throws IOException when the local server cannot start
         */
        public RatisMetadataServer start() throws IOException {
            Objects.requireNonNull(serverId, "serverId");
            Objects.requireNonNull(storageDirectory, "storageDirectory");
            if (peers.isEmpty()) {
                throw new IllegalArgumentException("At least one peer must be configured");
            }
            if (!peers.containsKey(serverId)) {
                throw new IllegalArgumentException(
                        "Peer list does not contain the local server id " + serverId);
            }

            Path metadataDirectory = storageDirectory.toPath();
            UUID effectiveGroupId = groupId;
            if (clusterName != null) {
                // Refuse a directory left over from another cluster before Ratis opens it. The
                // returned id is also the group id, so a restart reads the log under the same group
                // instead of forming a second group on the same storage.
                String clusterId =
                        MetadataDirectoryFormat.initialize(metadataDirectory, clusterName);
                if (!groupIdExplicit) {
                    effectiveGroupId = UUID.fromString(clusterId);
                }
            }
            if (effectiveGroupId == null) {
                effectiveGroupId = UUID.randomUUID();
            }
            HeldLock held = acquireDirectoryLock(metadataDirectory);
            try {
                RatisMetadataServer started =
                        startWithLock(metadataDirectory, effectiveGroupId, held);
                held = null;
                return started;
            } finally {
                if (held != null) {
                    held.release();
                }
            }
        }

        private RatisMetadataServer startWithLock(
                Path metadataDirectory, UUID effectiveGroupId, HeldLock held) throws IOException {
            // The marker lives at the metadata root and Ratis owns only the raft subdirectory, so
            // formatting Ratis storage never sees the marker.
            File raftStorage =
                    MetadataDirectoryFormat.raftStorageDirectory(metadataDirectory).toFile();
            boolean emptyDirectory =
                    !raftStorage.exists()
                            || raftStorage.listFiles() == null
                            || raftStorage.listFiles().length == 0;
            if (emptyDirectory) {
                if (!raftStorage.mkdirs() && !raftStorage.isDirectory()) {
                    throw new IOException("Cannot create metadata directory " + raftStorage);
                }
            }

            RaftProperties raftProperties = new RaftProperties(properties);
            RaftConfigKeys.Rpc.setType(raftProperties, SupportedRpcType.GRPC);
            RaftServerConfigKeys.setStorageDir(
                    raftProperties, java.util.Collections.singletonList(raftStorage));
            applyGrpcAddress(raftProperties, peers.get(serverId));

            List<RaftPeer> raftPeers = new ArrayList<>(peers.size());
            for (Map.Entry<String, String> peer : peers.entrySet()) {
                raftPeers.add(
                        RaftPeer.newBuilder()
                                .setId(peer.getKey())
                                .setAddress(peer.getValue())
                                .build());
            }
            RaftGroup raftGroup =
                    RaftGroup.valueOf(RaftGroupId.valueOf(effectiveGroupId), raftPeers);

            MetadataStateMachine metadata = new MetadataStateMachine();
            RatisMetadataStateMachine stateMachine = new RatisMetadataStateMachine(metadata);
            RaftServer.Builder builder =
                    RaftServer.newBuilder()
                            .setServerId(RaftPeerId.valueOf(serverId))
                            .setGroup(raftGroup)
                            .setStateMachine(stateMachine)
                            .setProperties(raftProperties);
            // Always state the option: leaving it unset makes Ratis attempt a format on restart,
            // which refuses a storage directory that already holds a log.
            builder.setOption(
                    emptyDirectory && formatIfEmpty
                            ? RaftStorage.StartupOption.FORMAT
                            : RaftStorage.StartupOption.RECOVER);

            RaftServer server = builder.build();
            server.start();
            LOG.info(
                    "Started Ratis metadata server {} for group {} with {} peer(s)",
                    serverId,
                    effectiveGroupId,
                    peers.size());
            return new RatisMetadataServer(
                    server, raftGroup, serverId, stateMachine, held.channel, held.lock);
        }

        /**
         * Takes the directory-wide lock that only one controller process may hold.
         *
         * <p>Ratis does not arbitrate between two processes pointing at one metadata directory, so
         * the second one would interleave a second log with the first. The lock is released by
         * {@link RatisMetadataServer#close()}.
         */
        private static HeldLock acquireDirectoryLock(Path metadataDirectory) throws IOException {
            FileChannel channel =
                    FileChannel.open(
                            metadataDirectory.resolve(MetadataDirectoryFormat.LOCK_FILE),
                            StandardOpenOption.CREATE,
                            StandardOpenOption.WRITE);
            FileLock lock;
            try {
                lock = channel.tryLock();
            } catch (OverlappingFileLockException e) {
                lock = null;
            } catch (IOException e) {
                channel.close();
                throw e;
            }
            if (lock == null) {
                channel.close();
                throw new ClusterException(
                        "Metadata directory "
                                + metadataDirectory.toAbsolutePath()
                                + " is already in use by another controller process");
            }
            return new HeldLock(channel, lock);
        }

        /** A held directory lock and the channel it belongs to. */
        private static final class HeldLock {
            private final FileChannel channel;
            private final FileLock lock;

            private HeldLock(FileChannel channel, FileLock lock) {
                this.channel = channel;
                this.lock = lock;
            }

            private void release() {
                try {
                    if (lock.isValid()) {
                        lock.release();
                    }
                } catch (IOException e) {
                    LOG.warn("Failed to release the metadata directory lock", e);
                }
                try {
                    if (channel.isOpen()) {
                        channel.close();
                    }
                } catch (IOException e) {
                    LOG.warn("Failed to close the metadata directory lock file", e);
                }
            }
        }

        /**
         * Binds the gRPC listener to the local peer's advertised address.
         *
         * <p>Ratis defaults the server port to 0 (ephemeral), while other controllers connect to
         * the port in the peer list. The advertised address is therefore the source of truth and
         * must be applied to the transport explicitly.
         */
        private static void applyGrpcAddress(RaftProperties raftProperties, String address) {
            int separator = address == null ? -1 : address.lastIndexOf(':');
            if (separator <= 0 || separator == address.length() - 1) {
                return;
            }
            String host = address.substring(0, separator);
            int port = Integer.parseInt(address.substring(separator + 1));
            GrpcConfigKeys.Server.setHost(raftProperties, host);
            GrpcConfigKeys.Server.setPort(raftProperties, port);
        }
    }
}
