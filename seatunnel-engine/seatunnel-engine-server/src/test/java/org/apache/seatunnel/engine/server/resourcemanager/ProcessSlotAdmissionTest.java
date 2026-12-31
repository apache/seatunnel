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

package org.apache.seatunnel.engine.server.resourcemanager;

import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.dag.physical.ResourceUtils;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.RequestSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotContext;
import org.apache.seatunnel.engine.server.service.slot.SlotService;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.internal.serialization.impl.HeapData;
import com.hazelcast.nio.serialization.HazelcastSerializationException;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.OperationAccessor;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ProcessSlotAdmissionTest {
    private final InternalSerializationService serializer =
            new DefaultSerializationServiceBuilder().build();

    @AfterEach
    void dispose() {
        serializer.dispose();
    }

    @Test
    void jobHeapMustBeAnExplicitPositiveIntegerOrOmitted() {
        JobConfig job = new JobConfig();
        assertEquals(0, ResourceUtils.requestedProcessHeapMb(job));
        job.setEnvOptions(Map.of("job", Map.of("process", Map.of("heap", Map.of("mb", 2048)))));
        assertEquals(2048, ResourceUtils.requestedProcessHeapMb(job));
        String key = EnvCommonOptions.JOB_PROCESS_HEAP_MB.key();
        job.setEnvOptions(Map.of(key, "1024"));
        assertEquals(1024, ResourceUtils.requestedProcessHeapMb(job));
        for (Object value : List.of(0, -1, "2g", 1.5, 4294967297L)) {
            job.setEnvOptions(Map.of(key, value));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ResourceUtils.requestedProcessHeapMb(job));
        }
    }

    @Test
    void legacyWorkerKeepsItsSlotContractAndCannotSilentlyLoseProcessRequirements() {
        // Compile an implementation of the original interface without either new overload.
        class LegacySlots implements SlotService {
            private int grants;

            @Override
            public SlotAndWorkerProfile requestSlot(long jobId, ResourceProfile resource) {
                grants++;
                return new SlotAndWorkerProfile();
            }

            @Override
            public void init() {}

            @Override
            public void reset() {}

            @Override
            public SlotContext getSlotContext(SlotProfile slot) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void releaseSlot(long jobId, SlotProfile slot) {}

            @Override
            public WorkerProfile getWorkerProfile() {
                return null;
            }

            @Override
            public void close() {}
        }
        LegacySlots slots = new LegacySlots();
        ResourceProfile resources = new ResourceProfile();
        slots.requestSlot(77L, resources);
        slots.requestSlot(77L, resources, null, 0);
        assertThrows(
                UnsupportedOperationException.class,
                () -> slots.requestSlot(77L, resources, "grant"));
        assertThrows(
                UnsupportedOperationException.class,
                () -> slots.requestSlot(77L, resources, "grant", 0));
        assertThrows(
                UnsupportedOperationException.class,
                () -> slots.requestSlot(77L, resources, null, 512));
        assertEquals(2, slots.grants);
    }

    @Test
    void onlyTrackedProcessRequestsCarryTheJobHeap() throws Exception {
        ResourceProfile resources = new ResourceProfile();
        RequestSlotOperation thread = new RequestSlotOperation(77L, resources, null, 2048);
        assertEquals(ResourceDataSerializerHook.REQUEST_SLOT_TYPE, thread.getClassId());
        byte[] bytes = serializer.toData(thread).toByteArray();
        assertArrayEquals(
                serializer.toData(new RequestSlotOperation(77L, resources)).toByteArray(), bytes);
        // In the original thread layout the job ID remains the last field.
        assertEquals(
                77L, serializer.createObjectDataInput(bytes).readLong(bytes.length - Long.BYTES));

        RequestSlotOperation process =
                serializer.toObject(
                        serializer.toData(
                                new RequestSlotOperation(77L, resources, "sequence", 2048)));
        assertEquals(
                ResourceDataSerializerHook.REQUEST_SLOT_WITH_SEQUENCE_TYPE, process.getClassId());
        Address master = new Address("localhost", 5801);
        NodeEngine node = mock(NodeEngine.class);
        SeaTunnelServer server = mock(SeaTunnelServer.class);
        SlotService slots = mock(SlotService.class);
        when(node.getMasterAddress()).thenReturn(master);
        when(server.getSlotService()).thenReturn(slots);
        thread.setNodeEngine(node);
        thread.setService(server);
        OperationAccessor.setCallerAddress(thread, master);
        thread.run();
        verify(slots).requestSlot(eq(77L), eq(resources));
        process.setNodeEngine(node);
        process.setService(server);
        OperationAccessor.setCallerAddress(process, master);
        process.run();
        verify(slots).requestSlot(eq(77L), any(ResourceProfile.class), eq("sequence"), eq(2048));
    }

    @Test
    void truncatedOrNegativeProcessHeapCannotFallBackToTheWorkerDefault() {
        byte[] message =
                serializer
                        .toData(
                                new RequestSlotOperation(
                                        77L, new ResourceProfile(), "sequence", -1))
                        .toByteArray();
        assertThrows(
                HazelcastSerializationException.class,
                () -> serializer.toObject(new HeapData(message)));
        byte[] truncated = Arrays.copyOf(message, message.length - Integer.BYTES);
        assertThrows(
                HazelcastSerializationException.class,
                () -> serializer.toObject(new HeapData(truncated)));
    }

    @Test
    void heartbeatCarriesExactCapacityWithoutLeakingInternalKeysIntoTags() throws Exception {
        WorkerProfile profile =
                new WorkerProfile(
                        new Address("localhost", 5801),
                        new ResourceProfile(),
                        new ResourceProfile(),
                        false,
                        new SlotProfile[0],
                        new SlotProfile[0],
                        Map.of("region", "west"));
        profile.setProcessCapacity(0, Set.of(1L, 2L, 3L), Set.of(1L, 3L), "insufficient memory");
        profile.recordProcessHeap(1L, 4096);
        profile.recordProcessHeap(3L, 1024);
        profile.recordProcessMemory(4096, 16384, 0, 2048L << 20, 2);
        profile.recordProcessIpc(1024, 512, 4, 8, 3);
        WorkerProfile worker = serializer.toObject(serializer.toData(profile));
        assertFalse(worker.accepts(42L));
        assertTrue(worker.accepts(42L, 2048));
        assertFalse(worker.accepts(42L, 2049));
        assertTrue(worker.accepts(1L));
        assertTrue(worker.accepts(1L, 4096));
        assertFalse(worker.accepts(1L, 1024));
        assertFalse(worker.accepts(2L, 256));
        assertFalse(worker.accepts(3L));
        assertTrue(worker.accepts(3L, 1024));
        assertEquals(profile.getAttributes(), worker.getAttributes());
        Map<String, String> summary = worker.processSummary();
        assertEquals("1024", summary.get("ipcBudgetBytes"));
        assertEquals("512", summary.get("ipcReservedBytes"));
        assertEquals("4", summary.get("ipcInboundBytes"));
        assertEquals("8", summary.get("ipcOutboundBytes"));
        assertEquals("3", summary.get("ipcPendingRequests"));
        assertFalse(summary.containsKey("1"));
        assertFalse(summary.containsKey("heap.1"));
    }

    @Test
    void coldStartsRespectHeapCeilingCgroupChargeAndStartupLimit() {
        WorkerProfile worker = new WorkerProfile();
        worker.setProcessCapacity(0, Set.of(3L), Set.of(3L));
        worker.recordProcessHeap(3L, 1024);
        worker.recordProcessMemory(4096, 16384, 0, 32768L << 20, 1);
        assertFalse(worker.accepts(42L, 16385));
        worker.recordProcessMemory(1024, 2048, 4096, (4096L << 20) - 1, 1);
        assertFalse(worker.accepts(42L, 256));
        worker.recordProcessMemory(1024, 2048, 4096, 4096L << 20, 1);
        assertTrue(worker.accepts(42L, 256));
        worker.recordProcessMemory(1024, 2048, 4096, 4096L << 20, 0);
        assertFalse(worker.accepts(42L, 256));
        assertTrue(worker.accepts(3L));
    }

    @Test
    void threadAndLegacyProfilesKeepTheirExistingSelectionRules() {
        WorkerProfile worker = new WorkerProfile();
        assertTrue(worker.accepts(42L, 2048));
        worker.setProcessCapacity(0, Set.of(1L), Set.of(1L));
        assertTrue(worker.accepts(1L));
        assertTrue(worker.accepts(1L, 2048));
        assertFalse(worker.accepts(42L, 2048));
    }
}
