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
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.AuxiliaryStateStores;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.internal.util.executor.UnblockableThread;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The client protocol operations read the checkpoint overview and history through the async
 * variants of {@link CheckpointMonitorService} on a Hazelcast thread that must not wait for a
 * response: a blocking read there failed with {@code AssertionError: Waiting for response on this
 * thread is illegal} (see issue 13504).
 *
 * <p>The first use of the backing store creates it, which registers a cluster listener and scans
 * the map. With assertions enabled Hazelcast throws that error for a wait on a thread implementing
 * {@link UnblockableThread}, so the creation must not run on the calling thread.
 */
class CheckpointMonitorServiceTest {

    private final CheckpointOverviewStateStore store = mock(CheckpointOverviewStateStore.class);

    private final AuxiliaryStateStores auxiliary = mock(AuxiliaryStateStores.class);

    /** The thread that served the store lookup; set by the mocked state stores. */
    private final AtomicReference<Thread> lookupThread = new AtomicReference<>();

    /** The unblockable thread that issued the read under test. */
    private final AtomicReference<Thread> callerThread = new AtomicReference<>();

    private CheckpointMonitorService newService() {
        EngineStateStores stateStores = mock(EngineStateStores.class);
        SeaTunnelEngineContext engineContext = mock(SeaTunnelEngineContext.class);
        when(engineContext.getStateStores()).thenReturn(stateStores);
        when(stateStores.auxiliary()).thenReturn(auxiliary);
        when(auxiliary.checkpointOverviewStateStore())
                .thenAnswer(
                        invocation -> {
                            Thread current = Thread.currentThread();
                            lookupThread.set(current);
                            // Same guard as AbstractInvocationFuture.registerWaiter with -ea.
                            if (current instanceof UnblockableThread) {
                                throw new AssertionError(
                                        "Waiting for response on this thread is illegal");
                            }
                            return store;
                        });
        when(store.getAsync(anyLong()))
                .thenAnswer(
                        invocation ->
                                new PassiveCompletableFuture<>(
                                        CompletableFuture.completedFuture(null)));
        return new CheckpointMonitorService(engineContext, 10);
    }

    @Test
    void firstOverviewReadCreatesTheStoreOffTheCallingThread() throws Exception {
        CheckpointMonitorService service = newService();
        verify(auxiliary, times(0)).checkpointOverviewStateStore();

        PassiveCompletableFuture<CheckpointOverview> future =
                overviewReadFromUnblockableThread(service);

        future.get();

        verify(auxiliary, times(1)).checkpointOverviewStateStore();
        assertLookupRanOffTheUnblockableCaller();
        verify(store, times(1)).getAsync(1L);
    }

    @Test
    void firstHistoryReadCreatesTheStoreOffTheCallingThread() throws Exception {
        CheckpointMonitorService service = newService();
        verify(auxiliary, times(0)).checkpointOverviewStateStore();

        PassiveCompletableFuture<List<CheckpointHistoryEntry>> future =
                callOnUnblockableThread(() -> service.getHistoryAsync(1L, null, 5, null));

        future.get();

        verify(auxiliary, times(1)).checkpointOverviewStateStore();
        assertLookupRanOffTheUnblockableCaller();
        verify(store, times(1)).getAsync(1L);
    }

    @Test
    void laterAsyncReadsReuseTheStoreWithoutAnotherLookup() throws Exception {
        CheckpointMonitorService service = newService();

        service.getOverviewAsync(1L).get();

        verify(auxiliary, times(1)).checkpointOverviewStateStore();
        Assertions.assertNotSame(
                Thread.currentThread(),
                lookupThread.get(),
                "the store must not be created on the calling thread");
        Assertions.assertTrue(service.getOverview(1L).isEmpty());

        service.getOverviewAsync(1L).get();
        service.getHistoryAsync(1L, null, 5, null).get();

        verify(auxiliary, times(1)).checkpointOverviewStateStore();
        verify(store, times(3)).getAsync(1L);
    }

    /** Reads the overview of job 1 from a thread Hazelcast forbids to wait for a response. */
    private PassiveCompletableFuture<CheckpointOverview> overviewReadFromUnblockableThread(
            CheckpointMonitorService service) throws Exception {
        return callOnUnblockableThread(() -> service.getOverviewAsync(1L));
    }

    private void assertLookupRanOffTheUnblockableCaller() {
        Assertions.assertNotNull(lookupThread.get());
        Assertions.assertFalse(lookupThread.get() instanceof UnblockableThread);
        Assertions.assertNotSame(callerThread.get(), lookupThread.get());
    }

    /**
     * Runs the action on a thread of the kind Hazelcast forbids to wait for a response, and returns
     * its result or rethrows its failure.
     */
    private <T> T callOnUnblockableThread(Callable<T> action) throws Exception {
        AtomicReference<T> result = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        UnblockableCaller caller =
                new UnblockableCaller(
                        () -> {
                            callerThread.set(Thread.currentThread());
                            try {
                                result.set(action.call());
                            } catch (Throwable t) {
                                failure.set(t);
                            }
                        });
        caller.start();
        caller.join();
        if (failure.get() != null) {
            throw new AssertionError("the read failed on the unblockable thread", failure.get());
        }
        Assertions.assertNotNull(result.get());
        return result.get();
    }

    /** A thread of the kind Hazelcast rejects response waits from. */
    private static final class UnblockableCaller extends Thread implements UnblockableThread {

        private UnblockableCaller(Runnable action) {
            super(action, "checkpoint-monitor-unblockable-caller");
        }
    }
}
