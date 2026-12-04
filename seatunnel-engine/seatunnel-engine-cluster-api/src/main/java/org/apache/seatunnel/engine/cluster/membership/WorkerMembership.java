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

package org.apache.seatunnel.engine.cluster.membership;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Collection;
import java.util.Optional;

/**
 * Worker membership as seen by the coordinator.
 *
 * <p>The Hazelcast control plane feeds this from the member view. The quorum control plane feeds it
 * from worker registration, heartbeat renewal and lease expiry. Callers only observe join and leave
 * events and the current set; they never see a control-plane-specific member type.
 */
@Experimental
public interface WorkerMembership {

    /**
     * Returns a snapshot of the workers currently considered alive.
     *
     * @return immutable snapshot, possibly empty
     */
    Collection<WorkerMember> members();

    /**
     * Looks up one worker.
     *
     * @param workerId stable worker identity
     * @return the worker when currently alive
     */
    Optional<WorkerMember> member(String workerId);

    /**
     * Registers a listener for future changes. The listener is not replayed the current set.
     *
     * @param listener listener to add
     */
    void addListener(WorkerMembershipListener listener);

    /**
     * Removes a previously registered listener.
     *
     * @param listener listener to remove
     * @return true when the listener was registered
     */
    boolean removeListener(WorkerMembershipListener listener);
}
