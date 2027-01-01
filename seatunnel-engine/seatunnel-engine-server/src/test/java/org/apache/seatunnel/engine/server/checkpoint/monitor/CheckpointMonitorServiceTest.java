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

package org.apache.seatunnel.engine.server.checkpoint.monitor;

import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.AuxiliaryStateStores;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The client protocol operations read the checkpoint overview and history through the async
 * variants of {@link CheckpointMonitorService}. The first use of the backing store creates it,
 * registers a distributed listener and scans the map, so the store has to exist before the first of
 * those reads arrives; otherwise that work runs on a Hazelcast operation thread.
 */
class CheckpointMonitorServiceTest {

    private final CheckpointOverviewStateStore store = mock(CheckpointOverviewStateStore.class);

    private final AuxiliaryStateStores auxiliary = mock(AuxiliaryStateStores.class);

    private CheckpointMonitorService newService() {
        EngineStateStores stateStores = mock(EngineStateStores.class);
        SeaTunnelEngineContext engineContext = mock(SeaTunnelEngineContext.class);
        when(engineContext.getStateStores()).thenReturn(stateStores);
        when(stateStores.auxiliary()).thenReturn(auxiliary);
        when(auxiliary.checkpointOverviewStateStore()).thenReturn(store);
        when(store.getAsync(anyLong()))
                .thenAnswer(
                        invocation ->
                                new PassiveCompletableFuture<>(
                                        CompletableFuture.completedFuture(null)));
        return new CheckpointMonitorService(engineContext, 10);
    }

    @Test
    void initCreatesTheStoreSoThatAsyncReadsDoNoLookup() throws Exception {
        CheckpointMonitorService service = newService();

        service.init();

        verify(auxiliary, times(1)).checkpointOverviewStateStore();

        service.getOverviewAsync(1L).get();
        service.getHistoryAsync(1L, null, 5, null).get();

        verify(auxiliary, times(1)).checkpointOverviewStateStore();
        verify(store, times(2)).getAsync(1L);
    }

    @Test
    void withoutInitTheFirstAsyncReadCreatesTheStoreOnTheCallingThread() throws Exception {
        CheckpointMonitorService service = newService();

        verify(auxiliary, times(0)).checkpointOverviewStateStore();

        service.getOverviewAsync(1L).get();

        verify(auxiliary, times(1)).checkpointOverviewStateStore();
        Assertions.assertTrue(service.getOverview(1L).isEmpty());
    }
}
