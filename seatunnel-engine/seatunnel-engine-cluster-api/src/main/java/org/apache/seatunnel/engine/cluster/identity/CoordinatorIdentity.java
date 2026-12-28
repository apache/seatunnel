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

package org.apache.seatunnel.engine.cluster.identity;

import org.apache.seatunnel.api.annotation.Experimental;

/**
 * Tells the engine whether this node is the ready coordinator and under which generation.
 *
 * <p>The Hazelcast control plane reports a generation that carries no fencing meaning, so the
 * implementation must state whether the generation can fence an old coordinator. Business code asks
 * for that capability instead of branching on the control-plane type.
 */
@Experimental
public interface CoordinatorIdentity {

    /** Generation used before the node has ever become a coordinator. */
    long NO_EPOCH = 0L;

    /**
     * Returns whether this node is the coordinator and has finished recovering its state.
     *
     * <p>A node that won an election but has not applied its metadata must still return false, so
     * clients never observe an empty coordinator.
     *
     * @return true when the node can serve coordinator requests
     */
    boolean isCoordinator();

    /**
     * Returns the current generation of this node's coordinatorship.
     *
     * @return generation, or {@link #NO_EPOCH} before this node ever became the coordinator
     */
    long epoch();

    /**
     * Returns whether an older generation can be rejected by receivers.
     *
     * <p>True on the quorum control plane, where the generation is the Raft term. False on the
     * Hazelcast control plane.
     *
     * @return true when {@link #epoch()} has fencing semantics
     */
    boolean supportsFencing();
}
