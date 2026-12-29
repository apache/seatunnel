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

import org.apache.seatunnel.resource.process.ipc.protocol.IpcFrameHeader;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.Semaphore;

/**
 * Bounds simultaneous data task restores in one job JVM. Reserve room for the IPC frame, decoded
 * state and nested split transfers. Enumerators and committers can always initialize independently.
 */
final class TaskRestoreLimiter {
    private static final int MAX_CONCURRENT_RESTORES = 8;
    private static final long BYTES_PER_RESTORE = 4L * IpcFrameHeader.MAX_PAYLOAD;
    private final Semaphore permits;

    TaskRestoreLimiter(long heapBytes) {
        long capacity =
                Math.max(1, Math.min(MAX_CONCURRENT_RESTORES, heapBytes / BYTES_PER_RESTORE));
        this.permits = new Semaphore((int) capacity);
    }

    /**
     * Reserves before WAITING_RESTORE reaches the master. The permit follows the state application,
     * including the wait for the enumerator, and is returned on success, failure or task close.
     */
    boolean tryAcquire(CompletionStage<Void> restored) {
        if (!permits.tryAcquire()) {
            return false;
        }
        restored.whenComplete((ignored, failure) -> permits.release());
        return true;
    }
}
