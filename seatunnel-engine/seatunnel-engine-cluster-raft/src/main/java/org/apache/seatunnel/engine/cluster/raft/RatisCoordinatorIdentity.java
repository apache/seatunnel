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
import org.apache.seatunnel.engine.cluster.identity.CoordinatorIdentity;

import java.util.Objects;

/**
 * Coordinator identity backed by Raft leadership.
 *
 * <p>Readiness means the local node is the leader and has applied the log up to its term's starting
 * point, so a client can never observe an empty metadata mirror. The generation is the Raft term,
 * and unlike the Hazelcast control plane it can be used to fence commands from an old coordinator.
 */
@Experimental
public final class RatisCoordinatorIdentity implements CoordinatorIdentity {

    private final RatisMetadataServer server;

    public RatisCoordinatorIdentity(RatisMetadataServer server) {
        this.server = Objects.requireNonNull(server, "server");
    }

    @Override
    public boolean isCoordinator() {
        return server.isLeaderReady();
    }

    @Override
    public long epoch() {
        return server.getCurrentTerm();
    }

    @Override
    public boolean supportsFencing() {
        return true;
    }
}
