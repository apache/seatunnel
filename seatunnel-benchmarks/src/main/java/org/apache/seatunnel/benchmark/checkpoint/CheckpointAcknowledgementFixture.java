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

package org.apache.seatunnel.benchmark.checkpoint;

import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.server.checkpoint.ActionState;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint;
import org.apache.seatunnel.engine.server.checkpoint.PendingCheckpoint;
import org.apache.seatunnel.engine.server.checkpoint.SubtaskStatus;
import org.apache.seatunnel.engine.server.checkpoint.TaskStatistics;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import java.lang.reflect.Constructor;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/** Builds the same per-task statistics as the coordinator without exposing engine internals. */
public final class CheckpointAcknowledgementFixture {
    private final Constructor<TaskStatistics> statistics;
    private final int parallelism;
    private final ActionStateKey key = new ActionStateKey("reader");
    private final TaskAcknowledgeOperation[] reports;
    private PendingCheckpoint pending;
    private PassiveCompletableFuture<CompletedCheckpoint> completion;

    public CheckpointAcknowledgementFixture(int parallelism) throws ReflectiveOperationException {
        this.parallelism = parallelism;
        if (parallelism <= 0) {
            throw new IllegalArgumentException("parallelism must be positive");
        }
        // Keep package-private engine construction outside the measured ACK loop.
        statistics = TaskStatistics.class.getDeclaredConstructor(Long.class, int.class);
        statistics.setAccessible(true);
        TaskGroupLocation group = new TaskGroupLocation(1L, 1, 1);
        CheckpointBarrier barrier = new CheckpointBarrier(1L, 0L, CheckpointType.CHECKPOINT_TYPE);
        reports = new TaskAcknowledgeOperation[parallelism];
        for (int i = 0; i < parallelism; i++) {
            ActionSubtaskState state = new ActionSubtaskState(key, i, List.of(new byte[32]));
            reports[i] =
                    new TaskAcknowledgeOperation(
                            new TaskLocation(group, 0, i), barrier, List.of(state));
        }
    }

    public void prepareCheckpoint() throws ReflectiveOperationException {
        Map<Long, TaskStatistics> tasks = new HashMap<>();
        for (TaskAcknowledgeOperation report : reports) {
            Long id = report.getTaskLocation().getTaskVertexId();
            tasks.put(id, statistics.newInstance(id, 1));
        }
        pending =
                new PendingCheckpoint(
                        1L,
                        1,
                        1L,
                        0L,
                        CheckpointType.CHECKPOINT_TYPE,
                        new HashSet<>(tasks.keySet()),
                        tasks,
                        Map.of(key, new ActionState(key, parallelism)));
        completion = pending.getCompletableFuture();
    }

    public long aggregateAcknowledgements() {
        long progress = 0;
        for (TaskAcknowledgeOperation report : reports) {
            pending.acknowledgeTask(
                    report.getTaskLocation(), report.getStates(), SubtaskStatus.RUNNING);
            progress += pending.getAcknowledgedSubtasks() + pending.getTotalSubtasks();
        }
        return progress;
    }

    public void verifyCheckpoint() {
        CompletedCheckpoint checkpoint = completion.getNow(null);
        if (checkpoint == null) {
            throw new IllegalStateException("The final ACK did not complete the checkpoint");
        }
        List<ActionSubtaskState> saved = checkpoint.getTaskStates().get(key).getSubtaskStates();
        for (int i = 0; i < parallelism; i++) {
            if (saved.get(i) != reports[i].getStates().get(0)) {
                throw new IllegalStateException("Missing or misplaced state for reader " + i);
            }
        }
    }
}
