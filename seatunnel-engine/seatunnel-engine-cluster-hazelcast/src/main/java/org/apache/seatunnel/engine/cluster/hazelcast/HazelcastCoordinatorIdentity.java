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

package org.apache.seatunnel.engine.cluster.hazelcast;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.identity.CoordinatorIdentity;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.instance.impl.HazelcastInstanceProxy;

import java.util.Objects;

/**
 * {@link CoordinatorIdentity} backed by the Hazelcast master member.
 *
 * <p>Hazelcast has no coordinator generation that can fence an old master, so the generation is
 * always {@link #NO_EPOCH} and {@link #supportsFencing()} is false. Callers that need fencing must
 * ask for the capability instead of assuming the generation means anything.
 */
@Experimental
public final class HazelcastCoordinatorIdentity implements CoordinatorIdentity {

    private final HazelcastInstanceImpl instance;

    /**
     * Creates the adapter for one Hazelcast member.
     *
     * @param hazelcastInstance member that hosts the engine
     * @throws IllegalArgumentException when the instance is not a local Hazelcast member
     */
    public HazelcastCoordinatorIdentity(HazelcastInstance hazelcastInstance) {
        Objects.requireNonNull(hazelcastInstance, "hazelcastInstance");
        if (hazelcastInstance instanceof HazelcastInstanceImpl) {
            this.instance = (HazelcastInstanceImpl) hazelcastInstance;
        } else if (hazelcastInstance instanceof HazelcastInstanceProxy) {
            this.instance = ((HazelcastInstanceProxy) hazelcastInstance).getOriginal();
        } else {
            throw new IllegalArgumentException(
                    "Expected a local Hazelcast member, got "
                            + hazelcastInstance.getClass().getName());
        }
    }

    @Override
    public boolean isCoordinator() {
        try {
            return instance.node.isMaster();
        } catch (RuntimeException e) {
            // The member may be shutting down; not being the coordinator is always safe.
            return false;
        }
    }

    @Override
    public long epoch() {
        return NO_EPOCH;
    }

    @Override
    public boolean supportsFencing() {
        return false;
    }
}
