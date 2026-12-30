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

package org.apache.seatunnel.engine.server.process.jvm;

import org.apache.seatunnel.common.utils.function.SupplierWithException;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Owns startup and termination of one local JVM. It never decides which tasks may run. */
@Slf4j
public final class ProcessDriver {
    private final long jobId;
    private final String session;
    private Path leaf;
    private Process process;
    private volatile boolean stopping;
    // No OS resources have been allocated yet. Once forked, this also waits for OS exit.
    private CompletionStage<Boolean> cleanup = CompletableFuture.completedFuture(true);

    public ProcessDriver(long jobId, String session) {
        this.session = session;
        this.jobId = jobId;
    }

    public SupplierWithException<InputStream, IOException> launch(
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
            cleanup =
                    CompletableFuture.completedFuture(
                            leaf == null || JobProcessCgroup.remove(leaf));
            throw error;
        }
        // If neither observer can be installed, retain the charge until OS death is verified.
        cleanup = CompletableFuture.completedFuture(false);
        try {
            cleanup = ProcessWatch.observe(process, leaf);
        } catch (RuntimeException | Error failure) {
            try {
                cleanup = ProcessWatch.observeHandle(process, leaf);
            } catch (RuntimeException | Error fallbackFailure) {
                failure.addSuppressed(fallbackFailure);
            }
            throw failure;
        }
        SupplierWithException<InputStream, IOException> replies = JobProcessReplies.worker(process);
        JobProcessRunner.writeSettings(config, leaf, session, process.getOutputStream());
        return replies;
    }

    public Path leaf() {
        return leaf;
    }

    public Process process() {
        return process;
    }

    public CompletionStage<Boolean> cleanup() {
        return cleanup;
    }

    public void disconnected(Throwable failure) {
        if (!stopping && process.isAlive()) {
            log.warn("Closing job {} JVM {} after channel loss", jobId, process.pid(), failure);
            abort();
        }
    }

    /** Before a channel exists there is no graceful shutdown protocol. */
    public void abort() {
        if (process != null && process.isAlive()) {
            process.toHandle().destroyForcibly();
        }
    }

    /** Graceful shutdown must keep stdin open. EOF is interpreted as loss of the parent. */
    public boolean release(JobProcessChannel channel, boolean published) {
        stopping = true;
        try {
            if (published && process.isAlive()) {
                try {
                    channel.request("shutdown");
                } catch (RuntimeException failure) {
                    log.warn("Cannot request shutdown of job JVM {}", jobId, failure);
                    abort();
                }
            }
            if (!published || !process.waitFor(3, TimeUnit.SECONDS)) {
                abort();
                process.waitFor(3, TimeUnit.SECONDS);
            }
        } catch (InterruptedException interrupted) {
            abort();
            Thread.currentThread().interrupt();
        } finally {
            channel.close();
        }
        if (process.isAlive()) {
            return false;
        }
        try {
            return Boolean.TRUE.equals(cleanup.toCompletableFuture().get(3, TimeUnit.SECONDS));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException failure) {
            log.warn("Exit observer still owns cleanup for job {}", jobId, failure);
        }
        return false;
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
    public interface MemoryCheck {
        void verify() throws IOException;
    }
}
