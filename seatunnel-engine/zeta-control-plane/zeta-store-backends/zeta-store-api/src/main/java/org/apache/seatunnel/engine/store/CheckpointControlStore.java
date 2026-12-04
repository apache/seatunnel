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

package org.apache.seatunnel.engine.store;

import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorStatus;

import java.util.Set;

/**
 * Authoritative recovery state of one pipeline's checkpoint coordinator.
 *
 * <p>A replacement coordinator reads the same status and task acknowledgements as its predecessor.
 * The store is independent of completed checkpoint snapshots, which use checkpoint storage. The
 * caller owns retry policy; implementations must preserve the documented semantics when reports are
 * retried or submitted concurrently.
 *
 * @param <T> identity of a starting task
 * @param <G> identity of a task group
 */
public interface CheckpointControlStore<T, G> {

    /** Returns the persisted status, or null if the pipeline has no registration. */
    CheckpointCoordinatorStatus getStatus();

    /**
     * Atomically replaces an existing coordinator status. A late callback must never resurrect a
     * status removed by terminal cleanup.
     *
     * @return previous status, or null if the coordinator was absent
     */
    CheckpointCoordinatorStatus replaceStatus(CheckpointCoordinatorStatus status);

    /** Returns the starting tasks that have finished emitting, or an empty set when absent. */
    Set<T> getReadyToCloseTasks();

    /**
     * Atomically unions the supplied identities with tasks already recorded for this pipeline.
     * Repeating a report after an ambiguous response must retain every concurrently reported task.
     */
    void addReadyToCloseTasks(Set<T> tasks);

    /** Drops the recovery set after terminal cleanup. */
    void clearReadyToCloseTasks();

    /** Returns whether the task group has already finished on the worker. */
    boolean isTaskGroupFinished(G taskGroup);
}
