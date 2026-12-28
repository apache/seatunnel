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

import java.util.Optional;

/**
 * Where the current coordinator is.
 *
 * <p>gRPC has no service discovery, so every node answers two questions from this directory: a
 * non-coordinator controller uses it to redirect a caller, and a caller uses it to find the first
 * address to try. On the quorum control plane the implementation is backed by the Raft server; the
 * Hazelcast control plane keeps its master lookup.
 */
@Experimental
public interface CoordinatorDirectory {

    /** @return true when this node is the ready coordinator and may serve coordinator methods */
    boolean isCoordinator();

    /** @return address of the current coordinator, empty while no coordinator is ready */
    Optional<String> coordinatorAddress();
}
