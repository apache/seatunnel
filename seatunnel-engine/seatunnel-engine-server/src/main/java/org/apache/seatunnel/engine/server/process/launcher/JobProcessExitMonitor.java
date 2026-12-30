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

package org.apache.seatunnel.engine.server.process.launcher;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.process.resource.JobProcessCgroup;

import java.nio.file.Path;
import java.util.concurrent.CompletionStage;

/** Observes one process, never the current process for a job ID. */
final class JobProcessExitMonitor {
    private JobProcessExitMonitor() {}

    /** Register before bootstrap I/O. A fallback observer still requires abandoning the launch. */
    static CompletionStage<Boolean> observe(Process process, Path leaf) {
        return afterExit(process.onExit(), leaf);
    }

    static CompletionStage<Boolean> observeHandle(Process process, Path leaf) {
        return afterExit(process.toHandle().onExit(), leaf);
    }

    private static CompletionStage<Boolean> afterExit(CompletionStage<?> exit, Path leaf) {
        return exit.thenApplyAsync(
                ignored -> leaf == null || JobProcessCgroup.remove(leaf),
                CompletableFuture.EXECUTOR);
    }
}
