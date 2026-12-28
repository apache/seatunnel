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

import org.apache.ratis.proto.RaftProtos.CommitInfoProto;
import org.apache.ratis.proto.RaftProtos.FollowerInfoProto;
import org.apache.ratis.proto.RaftProtos.RaftPeerProto;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.proto.RaftProtos.ServerRpcProto;
import org.apache.ratis.protocol.GroupInfoReply;
import org.apache.ratis.protocol.RaftPeer;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * A point-in-time view of the quorum: elected leader, term and how far each replica is behind.
 *
 * <p>This is the data an operator asks for with {@code quorum status}. It is read through the
 * leader, so both the identity of the leader and the commit positions of the other replicas come
 * from the same answer instead of being stitched together from local views.
 */
@Experimental
public final class QuorumStatus {

    /** Role of one replica in the group. */
    public enum Role {
        LEADER,
        FOLLOWER,
        CANDIDATE,
        UNKNOWN
    }

    /** One replica of the metadata group. */
    public static final class Replica {
        private final String id;
        private final String address;
        private final Role role;
        private final long commitIndex;
        private final long lag;

        public Replica(String id, String address, Role role, long commitIndex, long lag) {
            this.id = id;
            this.address = address;
            this.role = role;
            this.commitIndex = commitIndex;
            this.lag = lag;
        }

        public String getId() {
            return id;
        }

        public String getAddress() {
            return address;
        }

        public Role getRole() {
            return role;
        }

        public long getCommitIndex() {
            return commitIndex;
        }

        /** @return entries this replica is behind the most advanced replica */
        public long getLag() {
            return lag;
        }

        @Override
        public String toString() {
            return id + "@" + address + " " + role + " commit=" + commitIndex + " lag=" + lag;
        }
    }

    private final String leaderId;
    private final long term;
    private final List<Replica> replicas;

    private QuorumStatus(String leaderId, long term, List<Replica> replicas) {
        this.leaderId = leaderId;
        this.term = term;
        this.replicas = Collections.unmodifiableList(new ArrayList<>(replicas));
    }

    /** @return the elected leader, or empty when no leader is known */
    public Optional<String> getLeaderId() {
        return Optional.ofNullable(leaderId);
    }

    /** @return the current Raft term, or 0 when the reply did not carry one */
    public long getTerm() {
        return term;
    }

    /** @return every replica known to the group, ordered by peer id */
    public List<Replica> getReplicas() {
        return replicas;
    }

    public static QuorumStatus from(GroupInfoReply reply) {
        Objects.requireNonNull(reply, "reply");
        RaftPeerRole localRole =
                reply.getRoleInfoProto() == null
                        ? RaftPeerRole.UNRECOGNIZED
                        : reply.getRoleInfoProto().getRole();
        String localId =
                reply.getRoleInfoProto() == null ? null : idOf(reply.getRoleInfoProto().getSelf());
        String leaderId = leaderOf(reply, localRole, localId);
        long term = termOf(reply, localRole);

        Map<String, Long> commits = new LinkedHashMap<>();
        long highest = 0L;
        for (CommitInfoProto commit : reply.getCommitInfos()) {
            String id = idOf(commit.getServer());
            if (id != null) {
                commits.put(id, commit.getCommitIndex());
                highest = Math.max(highest, commit.getCommitIndex());
            }
        }

        List<String> peerIds = new ArrayList<>();
        Map<String, String> addresses = new LinkedHashMap<>();
        for (RaftPeer peer : reply.getGroup().getPeers()) {
            String id = peer.getId().toString();
            peerIds.add(id);
            addresses.put(id, peer.getAddress());
        }
        Collections.sort(peerIds);

        List<Replica> replicas = new ArrayList<>(peerIds.size());
        for (String id : peerIds) {
            long commit = commits.getOrDefault(id, 0L);
            replicas.add(
                    new Replica(
                            id,
                            addresses.get(id),
                            roleOf(id, leaderId, localId, localRole),
                            commit,
                            Math.max(0L, highest - commit)));
        }
        return new QuorumStatus(leaderId, term, replicas);
    }

    private static Role roleOf(String id, String leaderId, String localId, RaftPeerRole localRole) {
        if (id.equals(leaderId)) {
            return Role.LEADER;
        }
        if (id.equals(localId)) {
            switch (localRole) {
                case FOLLOWER:
                    return Role.FOLLOWER;
                case CANDIDATE:
                    return Role.CANDIDATE;
                default:
                    return Role.UNKNOWN;
            }
        }
        return Role.UNKNOWN;
    }

    private static String leaderOf(GroupInfoReply reply, RaftPeerRole localRole, String localId) {
        if (localRole == RaftPeerRole.LEADER) {
            return localId;
        }
        if (localRole != RaftPeerRole.FOLLOWER) {
            return null;
        }
        FollowerInfoProto follower = reply.getRoleInfoProto().getFollowerInfo();
        ServerRpcProto leader = follower == null ? null : follower.getLeaderInfo();
        return leader == null ? null : idOf(leader);
    }

    private static long termOf(GroupInfoReply reply, RaftPeerRole localRole) {
        if (localRole == RaftPeerRole.LEADER && reply.getRoleInfoProto() != null) {
            return reply.getRoleInfoProto().getLeaderInfo().getTerm();
        }
        if (reply.getLogInfoProto() == null || reply.getLogInfoProto().getCommitted() == null) {
            return 0L;
        }
        return reply.getLogInfoProto().getCommitted().getTerm();
    }

    private static String idOf(RaftPeerProto peer) {
        return peer == null ? null : peer.getId().toStringUtf8();
    }

    private static String idOf(ServerRpcProto peer) {
        return peer == null ? null : idOf(peer.getId());
    }

    @Override
    public String toString() {
        return "QuorumStatus{leader="
                + (leaderId == null ? "none" : leaderId)
                + ", term="
                + term
                + ", replicas="
                + replicas
                + '}';
    }
}
