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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.engine.cluster.rpc.InMemoryRpcDispatcher;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class CheckpointRpcServiceTest {

    private InMemoryRpcDispatcher dispatcher;
    private SeaTunnelServer server;
    private JobMaster jobMaster;
    private CheckpointManager checkpointManager;

    @BeforeEach
    void setUp() {
        dispatcher = new InMemoryRpcDispatcher();
        server = Mockito.mock(SeaTunnelServer.class);
        CoordinatorService coordinatorService = Mockito.mock(CoordinatorService.class);
        jobMaster = Mockito.mock(JobMaster.class);
        checkpointManager = Mockito.mock(CheckpointManager.class);
        Mockito.when(server.getCoordinatorService()).thenReturn(coordinatorService);
        Mockito.when(coordinatorService.getJobMaster(7L)).thenReturn(jobMaster);
        Mockito.when(jobMaster.getCheckpointManager()).thenReturn(checkpointManager);
    }

    @Test
    void registersEveryCheckpointMethod() {
        CheckpointRpcService.register(dispatcher, server);

        Assertions.assertTrue(dispatcher.handler(CheckpointRpc.CLOSE_IDLE_READER).isPresent());
        Assertions.assertTrue(dispatcher.handler(CheckpointRpc.LAST_CHECKPOINT_NOTIFY).isPresent());
        Assertions.assertTrue(dispatcher.handler(CheckpointRpc.SCHEMA_CHANGE_BEFORE).isPresent());
        Assertions.assertTrue(dispatcher.handler(CheckpointRpc.SCHEMA_CHANGE_AFTER).isPresent());
    }

    @Test
    void taskLocationRoundTripsIdentityFields() {
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);

        TaskLocation decoded =
                CheckpointRpc.decodeTaskLocationRequest(
                        CheckpointRpc.encodeTaskLocationRequest(location));

        Assertions.assertEquals(location.getTaskID(), decoded.getTaskID());
        Assertions.assertEquals(2, decoded.getTaskIndex());
        Assertions.assertEquals(7L, decoded.getTaskGroupLocation().getJobId());
        Assertions.assertEquals(3, decoded.getTaskGroupLocation().getPipelineId());
        Assertions.assertEquals(42L, decoded.getTaskGroupLocation().getTaskGroupId());
    }

    @Test
    void closeIdleReaderAndLastCheckpointNotifyReachTheCheckpointManager() {
        CheckpointRpcService.register(dispatcher, server);
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);

        CheckpointRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CheckpointRpc.CLOSE_IDLE_READER,
                        CheckpointRpc.encodeJobTaskRequest(7L, location)));
        CheckpointRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CheckpointRpc.LAST_CHECKPOINT_NOTIFY,
                        CheckpointRpc.encodeJobTaskRequest(7L, location)));

        Mockito.verify(checkpointManager).readyToCloseIdleTask(Mockito.eq(location));
        Mockito.verify(checkpointManager).readyToClose(Mockito.eq(location));
    }

    @Test
    void schemaChangeMethodsReachTheCheckpointManagerOfTheTaskJob() {
        CheckpointRpcService.register(dispatcher, server);
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);

        CheckpointRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CheckpointRpc.SCHEMA_CHANGE_BEFORE,
                        CheckpointRpc.encodeTaskLocationRequest(location)));
        CheckpointRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CheckpointRpc.SCHEMA_CHANGE_AFTER,
                        CheckpointRpc.encodeTaskLocationRequest(location)));

        Mockito.verify(checkpointManager).triggerSchemaChangeBeforeCheckpoint(Mockito.eq(location));
        Mockito.verify(checkpointManager).triggerSchemaChangeAfterCheckpoint(Mockito.eq(location));
    }
}
