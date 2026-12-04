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
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.exception.RetryableClusterException;
import org.apache.seatunnel.engine.cluster.exception.StaleCoordinatorException;
import org.apache.seatunnel.engine.cluster.metadata.MetadataCodec;
import org.apache.seatunnel.engine.cluster.metadata.MetadataRecord;

import org.apache.ratis.RaftConfigKeys;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.exceptions.NotLeaderException;
import org.apache.ratis.protocol.exceptions.StateMachineException;
import org.apache.ratis.rpc.SupportedRpcType;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Blocking, majority-committing client for the metadata log.
 *
 * <p>The coordinator uses it for writes only. Reads are served from the coordinator's local
 * metadata mirror, so the client exposes no read path. Failures are translated into the engine's
 * control-plane error model so callers never handle Ratis exception classes.
 */
@Experimental
public final class RatisMetadataClient implements Closeable {

    private final RaftClient client;
    private final RaftPeerId firstPeer;
    private final Map<String, String> configuredPeers;
    private final AtomicBoolean closed = new AtomicBoolean();

    private RatisMetadataClient(
            RaftClient client, RaftPeerId firstPeer, Map<String, String> configuredPeers) {
        this.client = client;
        this.firstPeer = firstPeer;
        this.configuredPeers = configuredPeers;
    }

    public static Builder newBuilder() {
        return new Builder();
    }

    /**
     * Commits a batch atomically and waits until a majority has persisted it.
     *
     * @param records records that must become visible together
     * @return commit position
     * @throws ClusterUnavailableException when the majority or the leader is unavailable
     * @throws StaleCoordinatorException when the caller's generation was fenced
     * @throws ClusterException when the state machine rejected the batch
     */
    public MetadataCommit submit(List<? extends MetadataRecord> records) {
        Objects.requireNonNull(records, "records");
        if (records.isEmpty()) {
            throw new IllegalArgumentException("Cannot submit an empty metadata batch");
        }
        if (closed.get()) {
            throw new ClusterUnavailableException("Metadata client is closed");
        }
        byte[] payload = MetadataCodec.encodeBatch(records);
        try {
            RaftClientReply reply = client.io().send(Message.valueOf(ByteString.copyFrom(payload)));
            if (!reply.isSuccess()) {
                throw translate(reply);
            }
            return new MetadataCommit(reply.getLogIndex());
        } catch (IOException e) {
            throw new ClusterUnavailableException("Failed to commit metadata batch", e);
        }
    }

    /**
     * Reads the leader, term and commit positions through the group.
     *
     * @return a point-in-time quorum view
     * @throws ClusterUnavailableException when no peer answers
     */
    public QuorumStatus readStatus() {
        ensureOpen();
        try {
            return QuorumStatus.from(
                    client.getGroupManagementApi(firstPeer).info(client.getGroupId()));
        } catch (IOException e) {
            throw new ClusterUnavailableException("Failed to read the quorum status", e);
        }
    }

    /**
     * Adds a controller by committing a new voter configuration.
     *
     * <p>The new controller must already be running with this group id and a metadata directory
     * initialized with the cluster id; the leader stages it, catches it up and commits the new
     * configuration. The current configuration is read from the group, not from the peers this
     * client was built with, so repeated membership changes do not depend on the caller updating
     * its peer list.
     *
     * @param peerId id of the controller to add
     * @param address Raft transport address of the controller
     * @return the quorum view after the change
     * @throws IllegalArgumentException when the id is already a voter
     * @throws ClusterUnavailableException when no leader can commit the configuration
     */
    public QuorumStatus addPeer(String peerId, String address) {
        Objects.requireNonNull(peerId, "peerId");
        Objects.requireNonNull(address, "address");
        ensureOpen();
        Map<String, String> target = currentConfiguration();
        if (target.containsKey(peerId)) {
            throw new IllegalArgumentException(
                    "Controller '"
                            + peerId
                            + "' is already a voter; remove it before changing its address");
        }
        target.put(peerId, address);
        return reconfigure(target, "add controller '" + peerId + "'");
    }

    /**
     * Removes a controller by committing a new voter configuration.
     *
     * <p>The removed controller should be stopped afterwards; until the change is committed it is
     * still part of the quorum.
     *
     * @param peerId id of the controller to remove
     * @return the quorum view after the change
     * @throws IllegalArgumentException when the id is not a voter or is the last one
     * @throws ClusterUnavailableException when no leader can commit the configuration
     */
    public QuorumStatus removePeer(String peerId) {
        Objects.requireNonNull(peerId, "peerId");
        ensureOpen();
        Map<String, String> target = currentConfiguration();
        if (target.remove(peerId) == null) {
            throw new IllegalArgumentException("Controller '" + peerId + "' is not a voter");
        }
        if (target.isEmpty()) {
            throw new IllegalArgumentException("Cannot remove the last controller of a quorum");
        }
        return reconfigure(target, "remove controller '" + peerId + "'");
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new ClusterUnavailableException("Metadata client is closed");
        }
    }

    /** Reads the committed voter list from the group, falling back to the configured peers. */
    private Map<String, String> currentConfiguration() {
        Map<String, String> target = new LinkedHashMap<>();
        for (QuorumStatus.Replica replica : readStatus().getReplicas()) {
            target.put(replica.getId(), replica.getAddress());
        }
        if (target.isEmpty()) {
            target.putAll(configuredPeers);
        }
        return target;
    }

    private QuorumStatus reconfigure(Map<String, String> target, String what) {
        List<RaftPeer> peers = new ArrayList<>(target.size());
        for (Map.Entry<String, String> peer : target.entrySet()) {
            peers.add(
                    RaftPeer.newBuilder().setId(peer.getKey()).setAddress(peer.getValue()).build());
        }
        RaftClientReply reply;
        try {
            reply = client.admin().setConfiguration(peers);
        } catch (IOException e) {
            throw new ClusterUnavailableException("Failed to " + what + " through the quorum", e);
        }
        if (!reply.isSuccess()) {
            Exception exception = reply.getException();
            throw new ClusterUnavailableException(
                    "Failed to "
                            + what
                            + ": "
                            + (exception == null ? "unknown reply" : exception.getMessage()),
                    exception);
        }
        return readStatus();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            client.close();
        } catch (IOException e) {
            throw new ClusterUnavailableException("Failed to close metadata client", e);
        }
    }

    private static ClusterException translate(RaftClientReply reply) {
        NotLeaderException notLeader = reply.getNotLeaderException();
        if (notLeader != null) {
            String suggested =
                    notLeader.getSuggestedLeader() == null
                            ? "unknown"
                            : notLeader.getSuggestedLeader().getAddress();
            return new RetryableClusterException(
                    "Metadata commit reached a non-leader controller; suggested leader: "
                            + suggested,
                    notLeader);
        }
        StateMachineException stateMachine = reply.getStateMachineException();
        if (stateMachine != null) {
            return new ClusterException(
                    "Metadata state machine rejected the batch: " + stateMachine.getMessage(),
                    stateMachine);
        }
        Exception exception = reply.getException();
        return new ClusterUnavailableException(
                "Metadata commit was not committed: "
                        + (exception == null ? "unknown reply" : exception.getMessage()),
                exception);
    }

    /** Position of a committed batch in the metadata log. */
    public static final class MetadataCommit {

        private final long logIndex;

        public MetadataCommit(long logIndex) {
            this.logIndex = logIndex;
        }

        /** @return log index the batch was committed at; monotonic for one leader */
        public long getLogIndex() {
            return logIndex;
        }

        @Override
        public String toString() {
            return "MetadataCommit{logIndex=" + logIndex + "}";
        }
    }

    /** Builds a client for one metadata group. */
    public static final class Builder {

        private UUID groupId;
        private final Map<String, String> peers = new LinkedHashMap<>();
        private RaftProperties properties = new RaftProperties();

        public Builder setGroupId(UUID groupId) {
            this.groupId = groupId;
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

        public RatisMetadataClient build() {
            Objects.requireNonNull(groupId, "groupId");
            if (peers.isEmpty()) {
                throw new IllegalArgumentException("At least one peer must be configured");
            }
            RaftProperties clientProperties = new RaftProperties(properties);
            RaftConfigKeys.Rpc.setType(clientProperties, SupportedRpcType.GRPC);

            List<RaftPeer> raftPeers = new ArrayList<>(peers.size());
            for (Map.Entry<String, String> peer : peers.entrySet()) {
                raftPeers.add(
                        RaftPeer.newBuilder()
                                .setId(peer.getKey())
                                .setAddress(peer.getValue())
                                .build());
            }
            RaftGroup group = RaftGroup.valueOf(RaftGroupId.valueOf(groupId), raftPeers);
            RaftClient client =
                    RaftClient.newBuilder()
                            .setRaftGroup(group)
                            .setProperties(clientProperties)
                            .build();
            return new RatisMetadataClient(
                    client, raftPeers.get(0).getId(), new LinkedHashMap<>(peers));
        }
    }
}
