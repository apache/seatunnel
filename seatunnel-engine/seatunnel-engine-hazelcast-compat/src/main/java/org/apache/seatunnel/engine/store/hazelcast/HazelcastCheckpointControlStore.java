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

package org.apache.seatunnel.engine.store.hazelcast;

import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorStatus;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.store.CheckpointControlStore;
import org.apache.seatunnel.engine.store.CheckpointStateKeys;

import com.hazelcast.map.IMap;

import java.util.Collections;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.function.UnaryOperator;

/** Reads and writes the checkpoint coordinator entries in the 3.1 running job state map. */
public final class HazelcastCheckpointControlStore<T, G> implements CheckpointControlStore<T, G> {
    private final IMap<Object, Object> states;
    private final UnaryOperator<T> wireTask;
    private final String statusKey;
    private final String readyToCloseKey;

    public HazelcastCheckpointControlStore(
            IMap<Object, Object> states, long jobId, int pipelineId) {
        this(states, jobId, pipelineId, UnaryOperator.identity());
    }

    HazelcastCheckpointControlStore(
            IMap<Object, Object> states, long jobId, int pipelineId, UnaryOperator<T> wireTask) {
        this.wireTask = wireTask;
        this.states = Objects.requireNonNull(states, "states");
        this.statusKey = statusKey(jobId, pipelineId);
        this.readyToCloseKey = readyToCloseKey(jobId, pipelineId);
    }

    public static String statusKey(long jobId, int pipelineId) {
        return CheckpointStateKeys.status(jobId, pipelineId);
    }

    public static String readyToCloseKey(long jobId, int pipelineId) {
        return CheckpointStateKeys.readyToClose(jobId, pipelineId);
    }

    @Override
    public CheckpointCoordinatorStatus getStatus() {
        return (CheckpointCoordinatorStatus) states.get(statusKey);
    }

    @Override
    public CheckpointCoordinatorStatus replaceStatus(CheckpointCoordinatorStatus status) {
        return (CheckpointCoordinatorStatus) states.replace(statusKey, status);
    }

    @Override
    @SuppressWarnings("unchecked")
    public Set<T> getReadyToCloseTasks() {
        Object value = states.get(readyToCloseKey);
        return value instanceof Set ? (Set<T>) value : Collections.emptySet();
    }

    @Override
    @SuppressWarnings("unchecked")
    public void addReadyToCloseTasks(Set<T> tasks) {
        Set<T> wireTasks = new HashSet<>(tasks.size());
        tasks.forEach(task -> wireTasks.add(wireTask.apply(task)));
        states.compute(
                readyToCloseKey,
                (ignored, value) -> {
                    Set<T> merged =
                            value instanceof Set ? new HashSet<>((Set<T>) value) : new HashSet<>();
                    merged.addAll(wireTasks);
                    return merged;
                });
    }

    @Override
    public void clearReadyToCloseTasks() {
        states.remove(readyToCloseKey);
    }

    @Override
    public boolean isTaskGroupFinished(G taskGroup) {
        return ExecutionState.FINISHED.equals(states.get(taskGroup));
    }
}
