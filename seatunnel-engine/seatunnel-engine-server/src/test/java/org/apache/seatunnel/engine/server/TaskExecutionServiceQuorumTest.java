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

import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.internal.serialization.Data;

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

    private static TaskExecutionService hazelcastFreeService() {
        return new TaskExecutionService(
                Mockito.mock(ClassLoaderService.class),
                null,
                Mockito.mock(SeaTunnelEngineContext.class),
                Mockito.mock(EventService.class),
                Mockito.mock(TaskPayloadSerializer.class));
    }
}
