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

package org.apache.seatunnel.engine.server.checkpoint;

import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.rpc.CheckpointTaskGateway;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.store.CheckpointControlStore;

import org.junit.jupiter.api.Test;

import com.hazelcast.spi.impl.InternalCompletableFuture;

import java.util.Collections;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class CheckpointTaskGatewayTest {
    @Test
    void taskNotificationsAcceptMemberFuturesWithoutChangingTheirCompletion() {
        TaskLocation task = new TaskLocation(new TaskGroupLocation(42L, 1, 3L), 1, 0);
        CheckpointPlan plan =
                CheckpointPlan.builder()
                        .pipelineId(1)
                        .pipelineSubtasks(Collections.singleton(task))
                        .startingSubtasks(Collections.singleton(task))
                        .pipelineActions(Collections.emptyMap())
                        .subtaskActions(Collections.emptyMap())
                        .build();
        InternalCompletableFuture<Void> fromMember = new InternalCompletableFuture<>();
        CheckpointTaskGateway gateway = mock(CheckpointTaskGateway.class, call -> fromMember);
        JobCheckpointManager manager = mock(JobCheckpointManager.class);
        when(manager.taskGateway()).thenReturn(gateway);
        CheckpointConfig config = new CheckpointConfig();
        config.setStorage(new CheckpointStorageConfig());
        PipelineCheckpointCoordinator coordinator =
                new PipelineCheckpointCoordinator(
                        manager,
                        null,
                        config,
                        42L,
                        plan,
                        null,
                        null,
                        mock(ExecutorService.class),
                        mock(CheckpointControlStore.class),
                        false,
                        null);
        try {
            CheckpointBarrier barrier =
                    new CheckpointBarrier(5, 1L, CheckpointType.CHECKPOINT_TYPE);
            CompletedCheckpoint completed = mock(CompletedCheckpoint.class);
            when(completed.getCheckpointType())
                    .thenReturn(CheckpointType.SCHEMA_CHANGE_BEFORE_POINT_TYPE);
            assertOneMemberFuture(fromMember, coordinator.startPipelineTasks());
            assertOneMemberFuture(fromMember, coordinator.sendCheckpointBarriers(barrier));
            assertOneMemberFuture(fromMember, coordinator.sendCheckpointCompletions(completed));
            assertOneMemberFuture(fromMember, coordinator.sendCheckpointEnds(completed));
            fromMember.complete(null);
            fromMember.join();
        } finally {
            coordinator.cleanPendingCheckpoint(
                    CheckpointCloseReason.CHECKPOINT_COORDINATOR_SHUTDOWN);
        }
    }

    private static void assertOneMemberFuture(Future<?> expected, Future<?>[] calls) {
        assertEquals(1, calls.length);
        assertSame(expected, calls[0]);
    }
}
