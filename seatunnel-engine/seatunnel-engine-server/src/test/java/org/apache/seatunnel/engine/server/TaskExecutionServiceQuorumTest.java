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

import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.api.source.event.ReaderOpenEvent;
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.metrics.JobMetricsUtil;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.rpc.CoordinatorReporter;
import org.apache.seatunnel.engine.server.service.slot.QuorumSlotService;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.Data;

import java.util.Collections;

class TaskExecutionServiceQuorumTest {

    @Test
    void aNodeWithoutHazelcastRejectsTheHazelcastDeployFrame() {
        TaskExecutionService service = hazelcastFreeService();
        try {
            Assertions.assertNull(service.getNodeEngine());

            ClusterUnavailableException failure =
                    Assertions.assertThrows(
                            ClusterUnavailableException.class,
                            () -> service.deployTask(Mockito.mock(Data.class)));

            Assertions.assertTrue(
                    failure.getMessage().contains("deployTask(TaskGroupImmutableInformation)"));
        } finally {
            service.shutdown();
        }
    }

    @Test
    void aHazelcastFreeServiceAnswersMetricsPullsWithoutFailing() {
        TaskExecutionService service = hazelcastFreeService();
        try {
            RawJobMetrics taskGroupMetrics =
                    service.collectTaskGroupMetrics(
                            Collections.singletonList(new TaskGroupLocation(1L, 1, 1L)));
            RawJobMetrics jobMetrics =
                    service.collectJobMetrics(Collections.singleton(1L), new String[] {"Source"});

            Assertions.assertTrue(
                    JobMetricsUtil.toJobMetrics(Collections.singletonList(taskGroupMetrics))
                            .getMetrics()
                            .isEmpty());
            Assertions.assertTrue(
                    JobMetricsUtil.toJobMetrics(Collections.singletonList(jobMetrics))
                            .getMetrics()
                            .isEmpty());
        } finally {
            service.shutdown();
        }
    }

    private static TaskExecutionService hazelcastFreeService() {
        return new TaskExecutionService(
                Mockito.mock(ClassLoaderService.class),
                null,
                Mockito.mock(SeaTunnelEngineContext.class),
                Mockito.mock(EventService.class),
                Mockito.mock(TaskPayloadSerializer.class));
    }

    @Test
    void reportsEventsAndStatusThroughTheCoordinatorReporter() {
        TaskExecutionService service =
                new TaskExecutionService(
                        Mockito.mock(ClassLoaderService.class),
                        null,
                        Mockito.mock(SeaTunnelEngineContext.class),
                        null,
                        Mockito.mock(TaskPayloadSerializer.class));
        CoordinatorReporter reporter = Mockito.mock(CoordinatorReporter.class);
        service.setCoordinatorReporter(reporter);
        try {
            ReaderOpenEvent event = new ReaderOpenEvent();
            service.reportEvent(event);
            Mockito.verify(reporter).reportEvent(event);

            TaskGroupLocation location = new TaskGroupLocation(1L, 1, 1L);
            TaskExecutionState state = new TaskExecutionState(location, ExecutionState.FAILED);
            service.notifyTaskStatusToMaster(location, state);
            Mockito.verify(reporter).reportTaskStatus(location, state);
            Assertions.assertFalse(service.isTaskGroupEnded(location));
        } finally {
            service.shutdown();
        }
    }

    @Test
    void fixedSlotsAreAssignedExhaustedAndReleased() throws Exception {
        TaskExecutionService service = Mockito.mock(TaskExecutionService.class);
        SlotServiceConfig config = new SlotServiceConfig();
        config.setSlotNum(2);
        config.setDynamicSlot(false);
        QuorumSlotService slots =
                new QuorumSlotService(new Address("127.0.0.1", 5804), service, config);
        slots.init();
        ResourceProfile request = new ResourceProfile(CPU.of(0), Memory.of(64L * 1024 * 1024));

        SlotAndWorkerProfile first = slots.requestSlot(1L, request);
        SlotAndWorkerProfile second = slots.requestSlot(2L, request);
        SlotAndWorkerProfile third = slots.requestSlot(3L, request);

        Assertions.assertNotNull(first.getSlotProfile());
        Assertions.assertNotNull(second.getSlotProfile());
        Assertions.assertNull(third.getSlotProfile());
        Assertions.assertEquals(1L, first.getSlotProfile().getOwnerJobID());
        Assertions.assertSame(
                service, slots.getSlotContext(first.getSlotProfile()).getTaskExecutionService());
        Assertions.assertEquals(2, slots.getWorkerProfile().getAssignedSlots().length);

        Assertions.assertThrows(
                WrongTargetSlotException.class,
                () -> slots.releaseSlot(99L, first.getSlotProfile()));

        slots.releaseSlot(1L, first.getSlotProfile());
        Assertions.assertNotNull(slots.requestSlot(4L, request).getSlotProfile());
        slots.close();
    }
}
