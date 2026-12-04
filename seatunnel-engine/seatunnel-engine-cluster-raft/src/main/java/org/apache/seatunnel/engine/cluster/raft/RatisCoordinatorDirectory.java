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
import org.apache.seatunnel.engine.rpc.CoordinatorDirectory;

import org.apache.ratis.protocol.RaftPeer;

import java.util.Objects;
import java.util.Optional;

/**
 * Coordinator discovery backed by the embedded Ratis server.
 *
 * <p>The RPC layer asks two questions: whether this node may serve coordinator methods (only a
 * leader that has applied the log up to the start of its term), and where the coordinator is. Both
 * answers come from the same election state, so a caller that is redirected always lands on the
 * node that committed the metadata it is about to read.
 */
@Experimental
public final class RatisCoordinatorDirectory implements CoordinatorDirectory {

    private final RatisMetadataServer server;
    private final int rpcPort;

    public RatisCoordinatorDirectory(RatisMetadataServer server) {
        this(server, -1);
    }

    /**
     * Creates a directory that reports the coordinator's engine RPC address.
     *
     * <p>Voter addresses are Raft ports, so a redirect built from them would send a caller to the
     * log-replication listener. Every controller is configured with the same {@code rpc-port}, so
     * the leader's host plus that port is the address a redirected caller may use.
     *
     * @param server local controller
     * @param rpcPort engine RPC port shared by the controllers, or a non-positive value to report
     *     the Raft peer address unchanged
     */
    public RatisCoordinatorDirectory(RatisMetadataServer server, int rpcPort) {
        this.server = Objects.requireNonNull(server, "server");
        this.rpcPort = rpcPort;
    }

    @Override
    public boolean isCoordinator() {
        return server.isLeaderReady();
    }

    @Override
    public Optional<String> coordinatorAddress() {
        String leaderId = server.getLeaderId();
        if (leaderId == null) {
            return Optional.empty();
        }
        for (RaftPeer peer : server.getGroup().getPeers()) {
            if (peer.getId().toString().equals(leaderId)) {
                return Optional.of(rpcPort > 0 ? rpcAddress(peer.getAddress()) : peer.getAddress());
            }
        }
        return Optional.empty();
    }

    private String rpcAddress(String raftAddress) {
        int separator = raftAddress.lastIndexOf(':');
        String host = separator < 0 ? raftAddress : raftAddress.substring(0, separator);
        return host + ":" + rpcPort;
    }

    /** @return current coordinator generation, the Raft term */
    public long generation() {
        return server.getCurrentTerm();
    }
}
