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

package org.apache.seatunnel.resource.process.worker.lifecycle;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** Resolves OS termination even when registration of the primary exit callback fails. */
@Slf4j
final class ProcessExitObserver {
    private ProcessExitObserver() {}

    /**
     * Observe OS exit from launch onwards, including a failed bootstrap before registration. A
     * failed callback is not an exit. Keep the slot reservation until termination is confirmed.
     */
    static CompletableFuture<Void> observe(Process process) {
        CompletableFuture<Void> exit = new CompletableFuture<>();
        Runnable poll = () -> checkExit(process, exit);
        Runnable useHandle = () -> register(() -> process.toHandle().onExit(), exit, poll);
        register(process::onExit, exit, useHandle);
        return exit;
    }

    /** Registration can fail immediately or the OS can fail to deliver the exit event. */
    private static void register(
            Supplier<CompletionStage<?>> register,
            CompletableFuture<Void> exit,
            Runnable fallback) {
        CompletionStage<?> event;
        try {
            event = register.get();
        } catch (RuntimeException failure) {
            log.warn("Cannot register executor exit callback", failure);
            fallback.run();
            return;
        }
        event.whenComplete(
                (ignored, failure) -> {
                    if (failure == null) {
                        exit.complete(null);
                    } else {
                        log.warn("Executor exit callback failed", failure);
                        fallback.run();
                    }
                });
    }

    /** Use the shared timer only when both OS callbacks are unavailable. */
    private static void checkExit(Process process, CompletableFuture<Void> exit) {
        if (!process.isAlive()) {
            exit.complete(null);
            return;
        }
        CompletableFuture.delayedExecutor(1, TimeUnit.SECONDS)
                .execute(() -> checkExit(process, exit));
    }
}
