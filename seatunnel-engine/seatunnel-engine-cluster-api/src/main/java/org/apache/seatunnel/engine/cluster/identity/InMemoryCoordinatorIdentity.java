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
 * In-memory {@link CoordinatorIdentity} for local mode and deterministic simulation.
 *
 * <p>Generations are monotonic: becoming the coordinator again requires a strictly newer
 * generation, so a simulated election can never move the cluster backwards.
 */
@Experimental
public final class InMemoryCoordinatorIdentity implements CoordinatorIdentity {

    private final boolean fencing;
    private volatile boolean coordinator;
    private volatile long epoch;

    /**
     * Creates an identity in the "not coordinator" state.
     *
     * @param supportsFencing whether this simulation models a fencing generation
     */
    public InMemoryCoordinatorIdentity(boolean supportsFencing) {
        this.fencing = supportsFencing;
    }

    /** Creates the identity of a single-process local coordinator with no fencing generation. */
    public static InMemoryCoordinatorIdentity localCoordinator() {
        InMemoryCoordinatorIdentity identity = new InMemoryCoordinatorIdentity(false);
        identity.becomeCoordinator(1L);
        return identity;
    }

    /**
     * Marks this node as the ready coordinator of a generation.
     *
     * @param newEpoch new generation, strictly greater than the previous one
     * @throws IllegalArgumentException unless the generation is positive and newer
     */
    public synchronized void becomeCoordinator(long newEpoch) {
        if (newEpoch <= NO_EPOCH) {
            throw new IllegalArgumentException("Coordinator epoch must be positive");
        }
        if (newEpoch <= epoch) {
            throw new IllegalArgumentException(
                    "Coordinator epoch must increase: current "
                            + epoch
                            + ", requested "
                            + newEpoch);
        }
        epoch = newEpoch;
        coordinator = true;
    }

    /**
     * Records a new generation without claiming coordinatorship, for example after observing a
     * newer coordinator.
     *
     * @param newEpoch observed generation, strictly greater than the previous one
     * @throws IllegalArgumentException unless the generation is positive and newer
     */
    public synchronized void observeEpoch(long newEpoch) {
        if (newEpoch <= epoch) {
            throw new IllegalArgumentException(
                    "Coordinator epoch must increase: current " + epoch + ", observed " + newEpoch);
        }
        epoch = newEpoch;
        coordinator = false;
    }

    /** Stops claiming coordinatorship without changing the last observed generation. */
    public void stepDown() {
        coordinator = false;
    }

    @Override
    public boolean isCoordinator() {
        return coordinator;
    }

    @Override
    public long epoch() {
        return epoch;
    }

    @Override
    public boolean supportsFencing() {
        return fencing;
    }
}
