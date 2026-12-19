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

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.impl.MemberImpl;
import com.hazelcast.internal.cluster.ClusterService;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.OperationService;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The live-profile refresh runs synchronously while request creation still runs — before the
 * aggregate future exists for the caller's grant deadline to cover. A hung worker RPC in the
 * refresh must give up within the caller-supplied budget instead of stalling the plan's allocation
 * lock (and, from the matcher, the single matcher thread) past the intended grant deadline, and a
 * thread interrupted mid-refresh must keep its interrupt flag so the epoch that requested the
 * interruption stops allocating.
 */
class SyncLiveWorkerProfileBudgetTest {

    @Test
    void syncLiveWorkerProfileReturnsNullWithinItsBudgetWhenTheRpcNeverCompletes()
            throws Exception {
        ResourceManager manager =
                new ResourceManagerFactory()
                        .createResourceManager(hungWorkerRpcNodeEngine(), new EngineConfig());
        try {
            long budgetNanos = TimeUnit.MILLISECONDS.toNanos(500);
            long start = System.nanoTime();
            WorkerProfile profile =
                    ((AbstractResourceManager) manager)
                            .syncLiveWorkerProfile(new Address("localhost", 5802), budgetNanos);
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            Assertions.assertNull(profile, "a hung profile RPC must yield a null profile");
            Assertions.assertTrue(
                    elapsedMillis >= 400,
                    "the wait must last for the supplied budget, took " + elapsedMillis + "ms");
            Assertions.assertTrue(
                    elapsedMillis < 5_000,
                    "the wait must not overrun the budget by far, took " + elapsedMillis + "ms");
        } finally {
            closeQuietly(manager);
        }
    }

    /**
     * The caller owns the interrupt policy: a matcher epoch reset interrupts the thread to stop its
     * allocations. The failed refresh must restore the flag instead of swallowing it, so the sweep
     * stops and the caller's grant wait aborts before a late grant can be published.
     */
    @Test
    void syncLiveWorkerProfileRestoresTheInterruptFlagWhenTheRpcWaitIsInterrupted()
            throws Exception {
        ResourceManager manager =
                new ResourceManagerFactory()
                        .createResourceManager(hungWorkerRpcNodeEngine(), new EngineConfig());
        try {
            Thread.currentThread().interrupt();
            WorkerProfile profile =
                    ((AbstractResourceManager) manager)
                            .syncLiveWorkerProfile(new Address("localhost", 5802), 500);
            Assertions.assertNull(profile, "an interrupted refresh must yield a null profile");
            Assertions.assertTrue(
                    Thread.currentThread().isInterrupted(),
                    "the interrupt flag must survive the failed refresh");
        } finally {
            // Clear the flag so it cannot leak into other work running on this thread.
            Thread.interrupted();
            closeQuietly(manager);
        }
    }

    /**
     * A reachable worker whose profile RPC never completes and never fires the adapter callback.
     */
    private static NodeEngine hungWorkerRpcNodeEngine() {
        NodeEngine nodeEngine = mock(NodeEngine.class);
        ClusterService clusterService = mock(ClusterService.class);
        when(nodeEngine.getClusterService()).thenReturn(clusterService);
        when(clusterService.getMember(any(Address.class))).thenReturn(mock(MemberImpl.class));

        OperationService operationService = mock(OperationService.class);
        when(nodeEngine.getOperationService()).thenReturn(operationService);
        InvocationBuilder builder = mock(InvocationBuilder.class);
        when(operationService.createInvocationBuilder(anyString(), any(Operation.class), any()))
                .thenReturn(builder);
        when(builder.setAsync()).thenReturn(builder);
        InvocationFuture<Object> neverCompleting = mock(InvocationFuture.class);
        when(neverCompleting.whenComplete(any())).thenAnswer(invocation -> neverCompleting);
        when(builder.invoke()).thenReturn(neverCompleting);
        return nodeEngine;
    }

    private static void closeQuietly(ResourceManager manager) {
        try {
            manager.close();
        } catch (Exception ignored) {
            // a mock-backed manager has nothing real to close
        }
    }
}
