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

package org.apache.seatunnel.engine.server.cluster;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.identity.CoordinatorIdentity;

import java.util.Objects;

/**
 * Leadership from a control-plane {@link CoordinatorIdentity}.
 *
 * <p>The identity already encodes the rule that a node which won an election but has not yet
 * applied its metadata is not a coordinator, so this adapter adds nothing to it: quorum leadership,
 * recovery completion and generation fencing stay in one place, and the engine keeps asking the
 * same question through {@link LeadershipSource}.
 */
@Experimental
public final class CoordinatorIdentityLeadershipSource implements LeadershipSource {

    private final CoordinatorIdentity identity;

    /**
     * Creates the source.
     *
     * @param identity control-plane identity of this node
     */
    public CoordinatorIdentityLeadershipSource(CoordinatorIdentity identity) {
        this.identity = Objects.requireNonNull(identity, "identity");
    }

    @Override
    public boolean isLeader() {
        return identity.isCoordinator();
    }
}
