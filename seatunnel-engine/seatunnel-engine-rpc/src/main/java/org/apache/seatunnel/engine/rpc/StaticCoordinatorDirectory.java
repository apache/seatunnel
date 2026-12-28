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

package org.apache.seatunnel.engine.rpc;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Objects;
import java.util.Optional;

/**
 * Fixed coordinator directory, used by local mode and tests.
 *
 * <p>It is also the base for adapters: a production directory replaces the fixed answer with a live
 * lookup but keeps the same two methods.
 */
@Experimental
public final class StaticCoordinatorDirectory implements CoordinatorDirectory {

    private final boolean coordinator;
    private final String coordinatorAddress;

    /**
     * Creates the directory.
     *
     * @param coordinator whether this node is the ready coordinator
     * @param coordinatorAddress address of the current coordinator, may be null
     */
    public StaticCoordinatorDirectory(boolean coordinator, String coordinatorAddress) {
        this.coordinator = coordinator;
        this.coordinatorAddress = coordinatorAddress;
    }

    @Override
    public boolean isCoordinator() {
        return coordinator;
    }

    @Override
    public Optional<String> coordinatorAddress() {
        return Optional.ofNullable(coordinatorAddress);
    }

    @Override
    public String toString() {
        return "CoordinatorDirectory(coordinator="
                + coordinator
                + ", address="
                + coordinatorAddress
                + ")";
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof StaticCoordinatorDirectory)) {
            return false;
        }
        StaticCoordinatorDirectory that = (StaticCoordinatorDirectory) other;
        return coordinator == that.coordinator
                && Objects.equals(coordinatorAddress, that.coordinatorAddress);
    }

    @Override
    public int hashCode() {
        return Objects.hash(coordinator, coordinatorAddress);
    }
}
