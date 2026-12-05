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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.common.exception.JobRestoreInProgressException;
import org.apache.seatunnel.engine.common.exception.MissingJobException;
import org.apache.seatunnel.engine.common.exception.RestoringJobException;
import org.apache.seatunnel.engine.common.exception.SavePointFailedException;
import org.apache.seatunnel.engine.common.exception.SavepointException;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.task.operation.NotifyTaskStatusOperation;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

class CoordinatorFailureCompatibilityTest {
    private final CoordinatorService coordinator =
            mock(CoordinatorService.class, CALLS_REAL_METHODS);

    @Test
    void onlyTheReleasedJobInfoEntryTranslatesMissingJobs() {
        MissingJobException missing = new MissingJobException(42);
        doThrow(missing).when(coordinator).getJobDagInfo(42);

        assertSame(
                missing,
                assertThrows(MissingJobException.class, () -> coordinator.getJobDagInfo(42)));
        JobNotFoundException released =
                assertThrows(JobNotFoundException.class, () -> coordinator.getJobInfo(42));
        assertEquals(missing.getMessage(), released.getMessage());
    }

    @Test
    void releasedTaskStatusOperationPreservesRestoringAndMissingJobFailures() {
        SeaTunnelServer member = mock(SeaTunnelServer.class);
        doReturn(coordinator).when(member).getCoordinatorService();
        TaskGroupLocation group = new TaskGroupLocation(42L, 1, 2L);
        TaskExecutionState state = new TaskExecutionState(group, ExecutionState.FINISHED);
        NotifyTaskStatusOperation operation = new NotifyTaskStatusOperation(group, state);
        operation.setService(member);
        doThrow(new RestoringJobException("restoring"), new MissingJobException(42))
                .when(coordinator)
                .reportTaskExecutionState(state);

        assertThrows(JobRestoreInProgressException.class, operation::runInternal);
        assertThrows(JobNotFoundException.class, operation::runInternal);
    }

    @Test
    void onlyTheReleasedSavepointEntryTranslatesAsyncFailures() {
        SavepointException failure = new SavepointException("checkpoint declined");
        CompletableFuture<Void> failed = new CompletableFuture<>();
        failed.completeExceptionally(failure);
        doReturn(new PassiveCompletableFuture<>(failed)).when(coordinator).triggerSavepoint(42);

        assertSame(
                failure,
                assertThrows(
                                CompletionException.class,
                                () -> coordinator.triggerSavepoint(42).join())
                        .getCause());
        Throwable released =
                assertThrows(CompletionException.class, () -> coordinator.savePoint(42).join())
                        .getCause();
        assertEquals(SavePointFailedException.class, released.getClass());
        assertEquals(failure.getMessage(), released.getMessage());
    }
}
