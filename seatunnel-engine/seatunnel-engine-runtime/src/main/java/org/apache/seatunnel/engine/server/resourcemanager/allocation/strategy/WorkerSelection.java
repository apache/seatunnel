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

package org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy;

import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerResources;

import java.util.List;
import java.util.Optional;

/**
 * Selects a worker from the candidates that satisfy a slot request. Selection chooses a target. The
 * worker confirms the reservation separately.
 */
public interface WorkerSelection {
    /** Starts the assignment accounting for a new scheduling pass. */
    default void resetAssignments() {}
    /** Records a worker observation when this strategy uses historical load. */
    default void recordLoad(WorkerResources profile) {}

    /**
     * Chooses one of the eligible workers for this allocation. An empty result leaves the request
     * unassigned.
     */
    Optional<WorkerResources> choose(List<WorkerResources> availableWorkers);
}
