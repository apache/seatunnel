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

package org.apache.seatunnel.engine.server.task.operation;

import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointEndOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskRestoreOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskStartOperation;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroup;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.AbstractTask;
import org.apache.seatunnel.engine.server.task.SinkAggregatedCommitterTask;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.task.operation.sink.SinkPrepareCommitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RequestSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceRegisterOperation;
import org.apache.seatunnel.engine.server.task.record.Barrier;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.stubbing.Answer;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class WorkerTaskOperationTest {

    private final TaskOperationService service = mock(TaskOperationService.class);
    private final TaskExecutionService tasks = mock(TaskExecutionService.class);
    private final TaskLocation reader = new TaskLocation(new TaskGroupLocation(1, 1, 1), 1, 3);
    private final TaskLocation enumerator = new TaskLocation(new TaskGroupLocation(1, 1, 2), 2, 0);
    private final RequestSplitOperation request = new RequestSplitOperation(reader, enumerator);

    @BeforeEach
    void bindOperationService() throws Exception {
        // Exercise both dispatch and the original handler without starting a cluster member.
        when(service.getTaskExecutionService()).thenReturn(tasks);
        doCallRealMethod().when(tasks).executeOperation(request);
        request.setService(service);
    }

    @Test
    void dispatchesSplitRequestToEnumeratorWithReaderIndex() throws Exception {
        TaskGroupContext original = mock(TaskGroupContext.class);
        TaskGroupContext replacement = mock(TaskGroupContext.class);
        TaskGroup group = mock(TaskGroup.class);
        SourceSplitEnumeratorTask<?> task = mock(SourceSplitEnumeratorTask.class);
        ClassLoader loader = new ClassLoader() {};
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        // Any second lookup sees the replacement, including one made just to fetch the loader.
        when(tasks.getActiveExecutionContext(enumerator.getTaskGroupLocation()))
                .thenReturn(original, replacement);
        when(original.getTaskGroup()).thenReturn(group);
        when(original.getClassLoader(enumerator.getTaskID())).thenReturn(loader);
        when(group.getTask(enumerator.getTaskID())).thenReturn(task);
        doAnswer(
                        call -> {
                            assertSame(loader, Thread.currentThread().getContextClassLoader());
                            return null;
                        })
                .when(task)
                .requestSplit(reader.getTaskIndex());

        assertSame(enumerator, request.getTargetTaskLocation());
        request.run();

        verify(tasks).executeOperation(request);
        verify(tasks).getActiveExecutionContext(enumerator.getTaskGroupLocation());
        verify(task).requestSplit(reader.getTaskIndex());
        assertSame(previous, Thread.currentThread().getContextClassLoader());
    }

    @Test
    void doesNotRetryAfterEnteringTheCallback() throws Exception {
        TaskGroupContext original = mock(TaskGroupContext.class);
        TaskGroup group = mock(TaskGroup.class);
        SourceSplitEnumeratorTask<?> task = mock(SourceSplitEnumeratorTask.class);
        when(tasks.getActiveExecutionContext(enumerator.getTaskGroupLocation()))
                .thenReturn(original);
        when(original.getTaskGroup()).thenReturn(group);
        when(group.getTask(enumerator.getTaskID())).thenReturn(task);
        TaskGroupContextNotFoundException failure =
                new TaskGroupContextNotFoundException("callback");
        doThrow(failure).when(task).requestSplit(reader.getTaskIndex());
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        assertSame(failure, assertThrows(TaskGroupContextNotFoundException.class, request::run));
        verify(tasks).getActiveExecutionContext(enumerator.getTaskGroupLocation());
        verify(service, never()).taskIsEnded(any());
        assertSame(previous, Thread.currentThread().getContextClassLoader());
    }

    @Test
    void registrationUsesTheResolvedAsyncBucket() throws Exception {
        SourceRegisterOperation registration = new SourceRegisterOperation(reader, enumerator);
        registration.setService(service);
        TaskGroupContext original = mock(TaskGroupContext.class);
        TaskGroup group = mock(TaskGroup.class);
        SourceSplitEnumeratorTask<?> task = mock(SourceSplitEnumeratorTask.class);
        TaskExecutionContext execution = mock(TaskExecutionContext.class);
        when(tasks.getActiveExecutionContext(enumerator.getTaskGroupLocation()))
                .thenReturn(original);
        when(original.getTaskGroup()).thenReturn(group);
        when(group.getTask(enumerator.getTaskID())).thenReturn(task);
        when(task.getExecutionContext()).thenReturn(execution);
        when(execution.getTaskExecutionService()).thenReturn(tasks);
        registration.runInternal();
        verify(tasks).asyncExecuteFunction(eq(original), any(Runnable.class));
    }

    @Test
    void prepareCommitDoesNotWaitForAReplacementCommitter() {
        TaskLocation committer = new TaskLocation(new TaskGroupLocation(1, 1, 3), 1, 0);
        SinkPrepareCommitOperation<?> prepare =
                new SinkPrepareCommitOperation<>(mock(Barrier.class), committer, null);
        prepare.setService(service);
        TaskGroupContextNotFoundException missing =
                new TaskGroupContextNotFoundException("committer removed");
        SinkAggregatedCommitterTask<?, ?> replacement = mock(SinkAggregatedCommitterTask.class);
        TaskGroupContext redeployed = groupWith(committer, replacement);
        when(tasks.getActiveExecutionContext(committer.getTaskGroupLocation()))
                .thenThrow(missing)
                .thenReturn(redeployed);

        assertSame(
                missing,
                assertThrows(TaskGroupContextNotFoundException.class, prepare::runInternal));
        verifyNoInteractions(replacement);
        verify(service, never()).taskIsEnded(any());
    }

    @Test
    void checkpointCompletionDoesNotWaitForAReplacement() {
        assertMissingCheckpointGroup(new CheckpointFinishedOperation(reader, 87L, true));
    }

    @Test
    void checkpointEndDoesNotWaitForAReplacement() {
        assertMissingCheckpointGroup(new CheckpointEndOperation(reader, 87L, true));
    }

    private void assertMissingCheckpointGroup(TaskOperation operation) {
        operation.setService(service);
        Task replacement = mock(Task.class);
        TaskGroupContext redeployed = groupWith(reader, replacement);
        when(tasks.getExecutionContext(reader.getTaskGroupLocation()))
                .thenThrow(new TaskGroupContextNotFoundException("checkpoint group removed"))
                .thenReturn(redeployed);

        SeaTunnelEngineException failure =
                assertThrows(SeaTunnelEngineException.class, operation::runInternal);
        assertTrue(failure.getMessage().contains("checkpoint group removed"));
        assertNull(failure.getCause());
        verifyNoInteractions(replacement);
        verify(service, never()).taskIsEnded(any());
    }

    @Test
    void restoreStopsAtTheLocallyFinishedGroupBeforeTheMasterSeesItsTerminalState() {
        TaskGroupLocation location = reader.getTaskGroupLocation();
        Task replacement = restoreTask();
        TaskGroupContextNotFoundException missing =
                new TaskGroupContextNotFoundException("no active task group");
        TaskGroupContext redeployed = groupWith(reader, replacement);
        when(tasks.getActiveExecutionContext(location)).thenThrow(missing).thenReturn(redeployed);
        when(tasks.isTaskGroupEnded(location)).thenReturn(true);
        when(service.taskIsEnded(location)).thenReturn(false);
        NotifyTaskRestoreOperation restore =
                new NotifyTaskRestoreOperation(reader, Collections.emptyList());
        restore.setService(service);

        SeaTunnelException failure = assertThrows(SeaTunnelException.class, restore::runInternal);
        assertSame(missing, failure.getCause());
        verifyNoInteractions(replacement);
        verify(tasks).getActiveExecutionContext(location);
    }

    @Test
    void restoreWaitsForDeploymentButDoesNotRetryRejectedSubmission() {
        TaskGroupLocation location = reader.getTaskGroupLocation();
        TaskGroupContext original = groupWith(reader, restoreTask());
        Task replacement = restoreTask();
        TaskGroupContext redeployed = groupWith(reader, replacement);
        when(tasks.getActiveExecutionContext(location))
                .thenThrow(new TaskGroupContextNotFoundException("deploying"))
                .thenReturn(original, redeployed);
        TaskGroupContextNotFoundException rejected =
                new TaskGroupContextNotFoundException("deployment closed during submission");
        doThrow(rejected).when(tasks).asyncExecuteFunction(eq(original), any(Runnable.class));
        NotifyTaskRestoreOperation restore =
                new NotifyTaskRestoreOperation(reader, Collections.emptyList());
        restore.setService(service);

        assertSame(
                rejected,
                assertThrows(TaskGroupContextNotFoundException.class, restore::runInternal));
        verify(tasks).asyncExecuteFunction(eq(original), any(Runnable.class));
        verifyNoInteractions(replacement);
    }

    private Task restoreTask() {
        Task task = mock(Task.class);
        TaskExecutionContext execution = mock(TaskExecutionContext.class);
        when(task.getExecutionContext()).thenReturn(execution);
        when(execution.getTaskExecutionService()).thenReturn(tasks);
        return task;
    }

    private static TaskGroupContext groupWith(TaskLocation location, Task task) {
        TaskGroup group = mock(TaskGroup.class);
        when(group.getTask(location.getTaskID())).thenReturn(task);
        TaskGroupContext context = mock(TaskGroupContext.class);
        when(context.getTaskGroup()).thenReturn(group);
        return context;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void checkpointCallbacksUseTheTaskLoaderAndRestoreTheCaller(boolean fail) throws Exception {
        TaskGroupContext retained = mock(TaskGroupContext.class);
        TaskGroup group = mock(TaskGroup.class);
        Task task = mock(Task.class);
        ClassLoader loader = new ClassLoader() {};
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        when(tasks.getExecutionContext(enumerator.getTaskGroupLocation())).thenReturn(retained);
        when(retained.getTaskGroup()).thenReturn(group);
        when(retained.getClassLoader(enumerator.getTaskID())).thenReturn(loader);
        when(group.getTask(enumerator.getTaskID())).thenReturn(task);

        Answer<Void> callback =
                call -> {
                    assertSame(loader, Thread.currentThread().getContextClassLoader());
                    if (fail) {
                        throw new IllegalStateException("failure in " + call.getMethod().getName());
                    }
                    return null;
                };
        doAnswer(callback).when(task).notifyCheckpointComplete(87L);
        doAnswer(callback).when(task).notifyCheckpointAborted(88L);
        doAnswer(callback).when(task).notifyCheckpointEnd(89L);

        for (TaskOperation operation :
                new TaskOperation[] {
                    new CheckpointFinishedOperation(enumerator, 87L, true),
                    new CheckpointFinishedOperation(enumerator, 88L, false),
                    new CheckpointEndOperation(enumerator, 89L, true)
                }) {
            operation.setService(service);
            if (fail) {
                SeaTunnelEngineException error =
                        assertThrows(SeaTunnelEngineException.class, operation::runInternal);
                assertTrue(
                        error.getMessage()
                                .contains("IllegalStateException: failure in notifyCheckpoint"));
                assertNull(error.getCause());
            } else {
                operation.runInternal();
            }
            assertSame(previous, Thread.currentThread().getContextClassLoader());
        }
        verify(task).notifyCheckpointComplete(87L);
        verify(task).notifyCheckpointAborted(88L);
        verify(task).notifyCheckpointEnd(89L);
    }

    @Test
    void startWaitsForDeploymentButDoesNotRetryTheCallback() {
        NotifyTaskStartOperation start = new NotifyTaskStartOperation(reader);
        start.setService(service);
        AbstractTask task = mock(AbstractTask.class);
        AbstractTask replacement = mock(AbstractTask.class);
        TaskGroupContext original = groupWith(reader, task);
        TaskGroupContext redeployed = groupWith(reader, replacement);
        when(tasks.getActiveExecutionContext(reader.getTaskGroupLocation()))
                .thenThrow(new TaskGroupContextNotFoundException("deploying"))
                .thenReturn(original, redeployed);
        TaskGroupContextNotFoundException failure =
                new TaskGroupContextNotFoundException("start callback");
        doThrow(failure).when(task).startCall();

        assertSame(
                failure, assertThrows(TaskGroupContextNotFoundException.class, start::runInternal));
        verify(task).startCall();
        verifyNoInteractions(replacement);
    }

    @Test
    void startDoesNotTreatNullPointerFailureAsMissingDeployment() {
        NotifyTaskStartOperation start = new NotifyTaskStartOperation(reader);
        start.setService(service);
        TaskGroupLocation group = reader.getTaskGroupLocation();
        NullPointerException failure = new NullPointerException("lookup failed");
        when(tasks.getActiveExecutionContext(group))
                .thenThrow(failure)
                .thenThrow(new AssertionError("retried"));

        assertSame(failure, assertThrows(NullPointerException.class, start::runInternal));
        verify(tasks).getActiveExecutionContext(group);
        verify(service, never()).taskIsEnded(any());
    }

    @Test
    void startDoesNotRetryAfterTheGroupHasEnded() {
        NotifyTaskStartOperation start = new NotifyTaskStartOperation(reader);
        start.setService(service);
        TaskGroupLocation group = reader.getTaskGroupLocation();
        TaskGroupContextNotFoundException missing =
                new TaskGroupContextNotFoundException("removed");
        when(tasks.getActiveExecutionContext(group))
                .thenThrow(missing)
                .thenThrow(new AssertionError("retried"));
        when(service.taskIsEnded(group)).thenReturn(true);

        assertSame(
                missing, assertThrows(TaskGroupContextNotFoundException.class, start::runInternal));
        verify(tasks).getActiveExecutionContext(group);
        verify(service).taskIsEnded(group);
    }

    @Test
    void stopsRetryingWhenTheEnumeratorGroupHasEnded() {
        TaskGroupLocation group = enumerator.getTaskGroupLocation();
        TaskGroupContextNotFoundException missing =
                new TaskGroupContextNotFoundException("removed");
        when(tasks.getActiveExecutionContext(group)).thenThrow(missing);
        when(service.taskIsEnded(group)).thenReturn(true);

        assertSame(missing, assertThrows(TaskGroupContextNotFoundException.class, request::run));
        verify(service).taskIsEnded(group);
        verify(tasks).getActiveExecutionContext(group);
    }
}
