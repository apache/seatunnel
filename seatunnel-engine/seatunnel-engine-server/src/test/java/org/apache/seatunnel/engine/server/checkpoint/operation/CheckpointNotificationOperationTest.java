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

package org.apache.seatunnel.engine.server.checkpoint.operation;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.ExecutionRef;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.serializable.CheckpointDataSerializerHook;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.internal.nio.BufferObjectDataInput;
import com.hazelcast.internal.nio.BufferObjectDataOutput;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;

import java.io.IOException;
import java.util.Collections;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CheckpointNotificationOperationTest {
    private static final TaskGroupLocation GROUP = new TaskGroupLocation(1L, 1, 2L);
    private static final TaskLocation TASK = new TaskLocation(GROUP, 1, 0);
    private static final long EXECUTION = 1L << 40;

    private final InternalSerializationService serialization =
            new DefaultSerializationServiceBuilder().build();
    private final SeaTunnelServer worker = mock(SeaTunnelServer.class);
    private final TaskExecutionService tasks = mock(TaskExecutionService.class);
    private final Task sink = mock(Task.class);

    @AfterEach
    void close() {
        serialization.dispose();
    }

    @Test
    void legacyMessagesKeepTheirLayoutAndCannotReachASlotBoundReplacement() throws Exception {
        CheckpointFinishedOperation complete = new CheckpointFinishedOperation(TASK, 7L, true);
        CheckpointEndOperation end = new CheckpointEndOperation(TASK, 7L, true);
        assertLegacyLayout(2, 11, complete);
        assertLegacyLayout(10, 12, end);
        TaskGroupContext context = installContext();
        try {
            assertThrows(TaskGroupContextNotFoundException.class, () -> deliver(complete));
            assertThrows(TaskGroupContextNotFoundException.class, () -> deliver(end));
            verify(sink, never()).notifyCheckpointComplete(7L);
            verify(sink, never()).notifyCheckpointEnd(7L);
        } finally {
            context.releaseResources();
        }
    }

    @Test
    void delayedDecisionsCannotReachAnotherExecutionAtTheSameLocation() throws Exception {
        TaskGroupContext context = installContext();
        try {
            assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> deliver(new CheckpointFinishedOperation(TASK, 7L, true, 0L)));
            assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> deliver(new CheckpointFinishedOperation(TASK, 7L, false, 0L)));
            assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> deliver(new CheckpointEndOperation(TASK, 7L, true, 0L)));
            verify(sink, never()).notifyCheckpointComplete(7L);
            verify(sink, never()).notifyCheckpointAborted(7L);
            verify(sink, never()).notifyCheckpointEnd(7L);

            // A finished sink still receives the final decision for its own execution.
            context.retainForCheckpoint();
            context.releaseResources();
            deliver(new CheckpointFinishedOperation(TASK, 7L, true, EXECUTION));
            deliver(new CheckpointFinishedOperation(TASK, 8L, false, EXECUTION));
            deliver(new CheckpointEndOperation(TASK, 7L, true, EXECUTION));
            verify(sink).notifyCheckpointComplete(7L);
            verify(sink).notifyCheckpointAborted(8L);
            verify(sink).notifyCheckpointEnd(7L);
        } finally {
            context.closeCheckpointAccess();
        }
    }

    private TaskGroupContext installContext() {
        TaskGroupImmutableInformation info = new TaskGroupImmutableInformation();
        info.setJobId(GROUP.getJobId());
        info.setTaskGroupLocation(GROUP);
        info.setExecutionId(EXECUTION);
        when(sink.getTaskID()).thenReturn(TASK.getTaskID());
        TaskGroupContext context =
                new TaskGroupContext(
                        ExecutionRef.of(info, "assignment"),
                        new TaskGroupDefaultImpl(GROUP, "sink", Collections.singletonList(sink)),
                        new ConcurrentHashMap<>(),
                        new ConcurrentHashMap<>(),
                        null);
        context.getClassLoaders().put(TASK.getTaskID(), getClass().getClassLoader());
        when(worker.getTaskExecutionService()).thenReturn(tasks);
        when(tasks.getExecutionContext(GROUP)).thenReturn(context);
        return context;
    }

    private void assertLegacyLayout(
            int type, int scopedType, CheckpointNotificationOperation operation)
            throws IOException {
        assertEquals(type, operation.getClassId());
        try (BufferObjectDataOutput out = serialization.createObjectDataOutput()) {
            operation.writeInternal(out);
            BufferObjectDataInput in = serialization.createObjectDataInput(out.toByteArray());
            in.readString();
            assertEquals(TASK, in.readObject(TaskLocation.class));
            assertEquals(7L, in.readLong());
            assertTrue(in.readBoolean());
            assertEquals(out.position(), in.position());
            CheckpointNotificationOperation scoped =
                    (CheckpointNotificationOperation)
                            new CheckpointDataSerializerHook().createFactory().create(scopedType);
            assertThrows(
                    IOException.class,
                    () ->
                            scoped.readInternal(
                                    serialization.createObjectDataInput(out.toByteArray())));
        }
    }

    private void deliver(CheckpointNotificationOperation operation) throws Exception {
        CheckpointNotificationOperation copy =
                serialization.toObject(serialization.toData(operation));
        assertEquals(operation.getClass(), copy.getClass());
        assertEquals(operation.getExecutionId(), copy.getExecutionId());
        copy.setService(worker);
        copy.runInternal();
    }
}
