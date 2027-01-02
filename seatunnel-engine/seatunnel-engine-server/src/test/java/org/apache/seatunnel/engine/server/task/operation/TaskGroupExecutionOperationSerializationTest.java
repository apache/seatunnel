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

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;
import org.apache.seatunnel.engine.server.service.slot.SlotContext;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.nio.BufferObjectDataInput;
import com.hazelcast.internal.nio.BufferObjectDataOutput;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/** Verify both the Hazelcast type IDs and the worker methods called after deserialization. */
class TaskGroupExecutionOperationSerializationTest {
    private static final TaskGroupLocation LOCATION = new TaskGroupLocation(7L, 1, 2L);
    private static final Long EXECUTION = 1L << 40;

    private final InternalSerializationService serialization =
            new DefaultSerializationServiceBuilder().build();
    private final SeaTunnelServer worker = mock(SeaTunnelServer.class);
    private final TaskExecutionService tasks = mock(TaskExecutionService.class);

    @BeforeEach
    void bindWorker() {
        when(worker.getTaskExecutionService()).thenReturn(tasks);
    }

    @AfterEach
    void tearDown() {
        serialization.dispose();
    }

    @Test
    void locationOnlyCommandsKeepTheirOriginalTypeAndPayload() throws Exception {
        assertLegacyLayout(13, new CancelTaskOperation(LOCATION));
        assertLegacyLayout(19, new CleanTaskGroupContextOperation(LOCATION));
        assertLegacyLayout(21, new CheckTaskGroupIsExecutingOperation(LOCATION));

        when(tasks.getActiveExecutionContext(LOCATION))
                .thenThrow(new TaskGroupContextNotFoundException("finished"));
        assertNull(invoke(new CancelTaskOperation(LOCATION, null)));
        assertNull(invoke(new CleanTaskGroupContextOperation(LOCATION, null)));
        assertEquals(false, invoke(new CheckTaskGroupIsExecutingOperation(LOCATION, null)));
        verify(tasks).cancelTaskGroup(LOCATION, null);
        verify(tasks).notifyCleanTaskGroupContext(LOCATION, null);
        verify(tasks).getActiveExecutionContext(LOCATION);
        verifyNoMoreInteractions(tasks);
    }

    /** The original reader expects the tracing context and location with nothing appended. */
    private void assertLegacyLayout(int typeId, TaskGroupExecutionOperation operation)
            throws IOException {
        assertEquals(typeId, operation.getClassId());
        try (BufferObjectDataOutput out = serialization.createObjectDataOutput()) {
            operation.writeInternal(out);
            BufferObjectDataInput in = serialization.createObjectDataInput(out.toByteArray());
            in.readString();
            assertEquals(LOCATION, in.readObject());
            assertEquals(out.position(), in.position());
        }
    }

    @Test
    void missingExecutionIdCannotTurnIntoLocationOnlyCancellation() throws IOException {
        CancelTaskOperation reader =
                (CancelTaskOperation) new TaskDataSerializerHook().createFactory().create(30);
        try (BufferObjectDataOutput out = serialization.createObjectDataOutput()) {
            new CancelTaskOperation(LOCATION).writeInternal(out);
            BufferObjectDataInput in = serialization.createObjectDataInput(out.toByteArray());
            assertThrows(IOException.class, () -> reader.readInternal(in));
        }
    }

    @Test
    void cancellationAndStatusKeepTheOriginalExecutionAcrossRetries() throws Exception {
        when(tasks.cancelTaskGroup(LOCATION, EXECUTION)).thenReturn(true, false);
        when(tasks.isTaskGroupExecuting(LOCATION, 0L)).thenReturn(true);
        CancelTaskOperation cancel = new CancelTaskOperation(LOCATION, EXECUTION);
        CheckTaskGroupIsExecutingOperation check =
                new CheckTaskGroupIsExecutingOperation(LOCATION, 0L);
        assertEquals(30, cancel.getClassId());
        assertEquals(32, check.getClassId());
        assertEquals(true, invoke(cancel));
        assertEquals(false, invoke(cancel));
        assertEquals(true, invoke(check));
        verify(tasks, times(2)).cancelTaskGroup(LOCATION, EXECUTION);
        verify(tasks).isTaskGroupExecuting(LOCATION, 0L);
        verifyNoMoreInteractions(tasks);
    }

    @Test
    void pendingCleanupPropagatesAndRetriesAgainstTheSameExecution() throws Exception {
        IllegalStateException pending = new IllegalStateException("execution still active");
        doThrow(pending).doNothing().when(tasks).notifyCleanTaskGroupContext(LOCATION, EXECUTION);
        CleanTaskGroupContextOperation clean =
                new CleanTaskGroupContextOperation(LOCATION, EXECUTION);
        assertEquals(31, clean.getClassId());
        assertSame(pending, assertThrows(IllegalStateException.class, () -> invoke(clean)));
        assertNull(invoke(clean));
        verify(tasks, times(2)).notifyCleanTaskGroupContext(LOCATION, EXECUTION);
        verifyNoMoreInteractions(tasks);
    }

    @Test
    void cancellationRetainsTheGrantUntilItExpires() throws Exception {
        SlotProfile grant =
                new SlotProfile(new Address("127.0.0.1", 5801), 4, new ResourceProfile(), "worker");
        grant.assign(LOCATION.getJobId(), "original");
        SlotService slots = mock(SlotService.class);
        SlotContext slot = mock(SlotContext.class);
        when(worker.getSlotService()).thenReturn(slots);
        when(slots.getSlotContext(grant))
                .thenReturn(slot)
                .thenThrow(new WrongTargetSlotException("expired"));
        when(tasks.cancelTaskGroup(LOCATION, EXECUTION, slot)).thenReturn(true);
        CancelTaskOperation cancel = new CancelTaskOperation(LOCATION, EXECUTION, grant);
        assertEquals(true, invoke(cancel));
        assertEquals(false, invoke(cancel));
        verify(tasks).cancelTaskGroup(LOCATION, EXECUTION, slot);
        verify(tasks).cancelTaskGroup(LOCATION, EXECUTION);
        verifyNoMoreInteractions(tasks);
    }

    @Test
    void resolutionStopsWhenTheOriginalAllocationExpires() throws Exception {
        SlotProfile grant =
                new SlotProfile(new Address("127.0.0.1", 5801), 4, new ResourceProfile(), "worker");
        grant.assign(LOCATION.getJobId(), "original");
        SlotService slots = mock(SlotService.class);
        SlotContext slot = mock(SlotContext.class);
        when(worker.getSlotService()).thenReturn(slots);
        when(slots.getSlotContext(grant))
                .thenReturn(slot)
                .thenThrow(new WrongTargetSlotException("expired allocation"));
        when(tasks.resolveExecutionId(LOCATION, slot)).thenReturn(EXECUTION);

        ResolveTaskGroupExecutionOperation resolve =
                new ResolveTaskGroupExecutionOperation(LOCATION, grant);
        assertEquals(33, resolve.getClassId());
        assertEquals(EXECUTION, invoke(resolve));
        assertNull(invoke(resolve));
        verify(slots, times(2)).getSlotContext(grant);
        verify(tasks).resolveExecutionId(LOCATION, slot);
        verifyNoMoreInteractions(tasks);
    }

    private Object invoke(TracingOperation request) throws Exception {
        TracingOperation copy = serialization.toObject(serialization.toData(request));
        assertEquals(request.getClass(), copy.getClass());
        copy.setService(worker);
        copy.runInternal();
        return copy.getResponse();
    }
}
