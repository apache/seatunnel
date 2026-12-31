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

package org.apache.seatunnel.resource.process.worker.executor;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcFrameHeader;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TaskRestoreLimiterTest {

    @Test
    @Timeout(5)
    void readerSnapshotReturnsItsPermitAfterFailureWhileRestoreIsActive() {
        TaskRestoreLimiter limiter = new TaskRestoreLimiter(IpcFrameHeader.MAX_PAYLOAD);
        CompletableFuture<Void> restore = new CompletableFuture<>();
        assertTrue(limiter.tryAcquire(restore));
        Assertions.assertThrows(
                IllegalStateException.class,
                () ->
                        limiter.runSnapshot(
                                () -> {
                                    throw new IllegalStateException("snapshot failed");
                                }));
        AtomicBoolean ran = new AtomicBoolean();
        limiter.runSnapshot(() -> ran.set(true));
        assertTrue(ran.get());
        assertFalse(limiter.tryAcquire(new CompletableFuture<>()));
        restore.complete(null);
        assertTrue(limiter.tryAcquire(CompletableFuture.completedFuture(null)));
    }

    @Test
    void smallHeapMakesProgressAndReturnsEachPermitExactlyOnce() {
        TaskRestoreLimiter limiter = new TaskRestoreLimiter(IpcFrameHeader.MAX_PAYLOAD);
        CompletableFuture<Void> first = new CompletableFuture<>();
        CompletableFuture<Void> second = new CompletableFuture<>();
        assertTrue(limiter.tryAcquire(first));
        assertFalse(limiter.tryAcquire(second));
        first.cancel(false);
        assertTrue(limiter.tryAcquire(second));
        assertFalse(limiter.tryAcquire(new CompletableFuture<>()));
        second.completeExceptionally(new IllegalStateException("restore failed"));
        assertTrue(limiter.tryAcquire(CompletableFuture.completedFuture(null)));
        assertTrue(limiter.tryAcquire(new CompletableFuture<>()));
    }

    @Test
    void capacityUsesTheResolvedFrameSizeOnSmallHeaps() {
        EngineConfig config = new EngineConfig();
        long heap = 192L << 20;
        IpcSettings defaults = IpcSettings.resolve(config, 1L << 30, 1, heap);
        TaskRestoreLimiter two = new TaskRestoreLimiter(heap, defaults.maxMessageBytes());
        assertTrue(two.tryAcquire(new CompletableFuture<>()));
        assertTrue(two.tryAcquire(new CompletableFuture<>()));
        assertFalse(two.tryAcquire(new CompletableFuture<>()));

        config.getJobProcessIpcConfig().setControlInflightMb(16);
        IpcSettings largerFrames = IpcSettings.resolve(config, 1L << 30, 1, heap);
        TaskRestoreLimiter one = new TaskRestoreLimiter(heap, largerFrames.maxMessageBytes());
        assertTrue(one.tryAcquire(new CompletableFuture<>()));
        assertFalse(one.tryAcquire(new CompletableFuture<>()));
    }

    @Test
    void capacityGrowsWithTheHeapAndIsBoundedAtEight() {
        for (int frames : new int[] {8, 16, 64}) {
            TaskRestoreLimiter limiter =
                    new TaskRestoreLimiter((long) frames * IpcFrameHeader.MAX_PAYLOAD);
            for (int i = 0; i < Math.min(8, frames / 4); i++) {
                assertTrue(limiter.tryAcquire(new CompletableFuture<>()));
            }
            assertFalse(limiter.tryAcquire(new CompletableFuture<>()));
        }
    }
}
