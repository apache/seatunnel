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

package org.apache.seatunnel.engine.server.process;

import org.apache.seatunnel.common.utils.function.SupplierWithException;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletionStage;

/** One startup attempt, confined to its launching thread until handed to the manager. */
final class JobProcessLauncher {
    private final long jobId;
    Path leaf;
    Process process;
    // No OS resources have been allocated yet. Once forked, this also waits for OS exit.
    CompletionStage<Boolean> cleanup = CompletableFuture.completedFuture(true);

    JobProcessLauncher(long jobId) {
        this.jobId = jobId;
    }

    SupplierWithException<InputStream, IOException> launch(
            EngineConfig config,
            int heapMb,
            int port,
            long haltMillis,
            JobProcessCgroup limits,
            MemoryCheck check)
            throws IOException {
        ProcessBuilder builder = command(heapMb, port, haltMillis);
        if (limits != null) {
            leaf =
                    limits.prepare(
                            jobId,
                            path -> {
                                leaf = path;
                                cleanup = CompletableFuture.completedFuture(false);
                            });
        }
        try {
            check.verify();
            process = JobProcessReplies.start(builder, leaf);
        } catch (IOException | RuntimeException | Error error) {
            cleanup = CompletableFuture.completedFuture(remove(leaf));
            throw error;
        }
        // Install the exit observer before any fallible bootstrap. Never drain the cgroup
        // on the JDK process reaper thread, other jobs must still observe their own exits.
        final Path group = leaf;
        try {
            cleanup =
                    process.onExit()
                            .thenApplyAsync(ignored -> remove(group), CompletableFuture.EXECUTOR);
        } catch (RuntimeException | Error error) {
            // Do not release a charge on a signal alone. If installing the normal observer
            // failed, keep tracking this process through its handle until it actually exits.
            cleanup = CompletableFuture.completedFuture(false);
            try {
                cleanup =
                        process.toHandle()
                                .onExit()
                                .thenApplyAsync(
                                        ignored -> remove(group), CompletableFuture.EXECUTOR);
            } catch (RuntimeException | Error fallbackFailure) {
                error.addSuppressed(fallbackFailure);
            }
            // The manager aborts the launch and tracks OS liveness if both observers failed.
            throw error;
        }
        SupplierWithException<InputStream, IOException> replies = JobProcessReplies.worker(process);
        JobProcessRunner.writeSettings(config, group, process.getOutputStream());
        return replies;
    }

    /** Called by the manager on any failure before a Child takes ownership of the process. */
    void abort() {
        if (process != null && process.isAlive()) {
            process.destroyForcibly();
        }
    }

    private static boolean remove(Path group) {
        return group == null || JobProcessCgroup.remove(group);
    }

    private ProcessBuilder command(int heapMb, int port, long haltMillis) {
        ProcessBuilder builder =
                new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Xmx" + heapMb + "m",
                        "-XX:+ExitOnOutOfMemoryError",
                        "-Dseatunnel.logs.file_name=worker-process-" + port + "-" + jobId,
                        "-cp",
                        System.getProperty(
                                "surefire.real.class.path", System.getProperty("java.class.path")),
                        JobProcessRunner.class.getName(),
                        Long.toString(jobId),
                        Long.toString(haltMillis));
        for (String key :
                List.of(
                        "file.encoding",
                        "seatunnel.config",
                        "SEATUNNEL_HOME",
                        "seatunnel.home",
                        "log4j2.configurationFile",
                        "seatunnel.logs.path")) {
            if (System.getProperty(key) != null) {
                builder.command().add(1, "-D" + key + "=" + System.getProperty(key));
            }
        }
        builder.redirectError(ProcessBuilder.Redirect.INHERIT);
        return builder;
    }

    @FunctionalInterface
    interface MemoryCheck {
        void verify() throws IOException;
    }
}
