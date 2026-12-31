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

import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.task.operation.source.RequestSplitOperation;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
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
        TaskGroupContext group = mock(TaskGroupContext.class);
        SourceSplitEnumeratorTask<?> task = mock(SourceSplitEnumeratorTask.class);
        when(tasks.getExecutionContext(enumerator.getTaskGroupLocation())).thenReturn(group);
        when(group.getClassLoader(enumerator.getTaskID())).thenReturn(getClass().getClassLoader());
        when(tasks.getTask(enumerator)).thenReturn(task);

        request.run();

        verify(tasks).executeOperation(request);
        verify(task).requestSplit(reader.getTaskIndex());
    }

    @Test
    void stopsRetryingWhenTheEnumeratorGroupHasEnded() {
        TaskGroupLocation group = enumerator.getTaskGroupLocation();
        TaskGroupContextNotFoundException missing =
                new TaskGroupContextNotFoundException("removed");
        when(tasks.getExecutionContext(group)).thenThrow(missing);
        when(service.taskIsEnded(group)).thenReturn(true);

        assertSame(missing, assertThrows(TaskGroupContextNotFoundException.class, request::run));
        verify(service).taskIsEnded(group);
        verify(tasks).getExecutionContext(group);
    }
}
