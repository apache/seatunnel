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

import org.apache.seatunnel.common.utils.function.SupplierWithException;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.process.child.JobProcessRunner;
import org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel;
import org.apache.seatunnel.engine.server.process.ipc.ReplyChannel;
import org.apache.seatunnel.engine.server.process.resource.JobProcessCgroup;

import lombok.extern.slf4j.Slf4j;

import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Owns startup and termination of one local JVM. It never decides which tasks may run. */
@Slf4j
public final class JobProcessLauncher {
    private static final boolean WINDOWS = File.separatorChar == '\\';
    // Only remember files created by this launcher. A job JVM can outlive the worker, so
    // remove its classpath as soon as it reaches main(), keeping onExit as a startup fallback.
    private static final Map<Process, Path> ARGUMENT_FILES = new ConcurrentHashMap<>();

    static Process start(ProcessBuilder builder, Path leaf) throws IOException {
        if (WINDOWS) {
            builder.redirectOutput(ProcessBuilder.Redirect.INHERIT);
            return startWithWindowsClassPath(builder);
        }
        // Pass paths positionally. Move into the cgroup before exec, and preserve the PID and
        // inherited stdout pipe on fd 3 before the JVM can write even its first byte.
        builder.command()
                .addAll(
                        0,
                        List.of(
                                "/bin/sh",
                                "-ec",
                                "if [ -n \"$1\" ]; then echo $$ > \"$1/cgroup.procs\" || exit 125; fi; "
                                        + "shift; exec \"$@\" 3>&1 1>&2",
                                "seatunnel-job",
                                leaf == null ? "" : leaf.toString()));
        return builder.start();
    }

    /** Keep a long expanded driver/connector class path below the Windows command line limit. */
    public static Process startWindows(ProcessBuilder builder) throws IOException {
        Process standalone = startWithWindowsClassPath(builder);
        if (ARGUMENT_FILES.containsKey(standalone)) {
            standalone.onExit().thenRun(() -> removeArgs(standalone));
        }
        return standalone;
    }

    // The managed path must publish the handle before installing an exit observer. Its
    // existing observer owns the argument file even if startup fails before the handshake.
    private static Process startWithWindowsClassPath(ProcessBuilder builder) throws IOException {
        List<String> command = builder.command();
        if (String.join(" ", command).length() < 30_000) {
            return builder.start();
        }
        int index = command.indexOf("-cp") + 1;
        if (index == 0 || index >= command.size()) {
            throw new IOException("Missing job JVM class path");
        }
        Path args = Files.createTempFile("seatunnel-job-classpath-", ".args");
        try {
            // The native launcher, not the JVM's file.encoding, reads this single quoted value.
            Charset encoding =
                    Charset.forName(
                            System.getProperty(
                                    "native.encoding",
                                    System.getProperty(
                                            "sun.jnu.encoding", Charset.defaultCharset().name())));
            String classPath =
                    command.get(index)
                            .replace("\\", "\\\\")
                            .replace("\"", "\\\"")
                            .replace("\r", "\\r")
                            .replace("\n", "\\n");
            Files.writeString(args, "\"" + classPath + "\"", encoding);
            command.set(index, "@" + args);
            Process process = builder.start();
            ARGUMENT_FILES.put(process, args);
            return process;
        } catch (IOException | RuntimeException error) {
            removeArgs(args);
            throw error;
        }
    }

    public static SupplierWithException<InputStream, IOException> listenForWindowsReply(
            Process process) throws IOException {
        return ReplyChannel.listen(process, () -> removeArgs(process));
    }

    private static void removeArgs(Process process) {
        Path args = ARGUMENT_FILES.remove(process);
        if (args != null) {
            removeArgs(args);
        }
    }

    private static void removeArgs(Path args) {
        try {
            Files.deleteIfExists(args);
        } catch (IOException e) {
            log.warn("Cannot remove job class path file {}", args, e);
        }
    }

    /**
     * Send only settings used by task execution. Keep credentials and cluster config out of IPC.
     */
    private static void writeSettings(
            EngineConfig config, Path leaf, String session, OutputStream stream)
            throws IOException {
        DataOutputStream out = new DataOutputStream(stream);
        out.writeUTF(leaf == null ? "" : leaf.toString());
        out.writeUTF(session);
        out.writeUTF(config.getTaskExecutionThreadShareMode().name());
        out.writeInt(config.getTimerFlushPoolSize());
        out.writeInt(config.getJobMetricsBackupInterval());
        out.writeBoolean(config.isClassloaderCacheMode());
        out.writeBoolean(config.isStainTraceEnabled());
        out.writeInt(config.getStainTraceSampleRate());
        out.writeInt(config.getStainTraceMaxTracesPerSecondPerWorker());
        out.writeInt(config.getStainTraceMaxEntriesPerTrace());
        out.writeBoolean(config.isStainTracePropagateToAllSplits());
        out.flush();
    }

    private final long jobId;
    private final String session;
    private Path leaf;
    private Process process;
    private volatile boolean stopping;
    // No OS resources have been allocated yet. Once forked, this also waits for OS exit.
    private CompletionStage<Boolean> cleanup = CompletableFuture.completedFuture(true);

    public JobProcessLauncher(long jobId, String session) {
        this.session = session;
        this.jobId = jobId;
    }

    public SupplierWithException<InputStream, IOException> launch(
            EngineConfig config,
            int heapMb,
            int port,
            long haltMillis,
            JobProcessCgroup limits,
            JobProcessDirectory directory,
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
        Path record = null;
        try {
            check.verify();
            record = directory.prepare(session, leaf);
            process = start(builder, leaf);
        } catch (IOException | RuntimeException | Error error) {
            boolean cleaned = leaf == null || JobProcessCgroup.remove(leaf);
            cleanup = CompletableFuture.completedFuture(cleaned);
            directory.release(record, cleaned);
            throw error;
        }
        // If neither observer can be installed, retain the charge until OS death is verified.
        cleanup = CompletableFuture.completedFuture(false);
        Path intent = record;
        try {
            cleanup = JobProcessExitMonitor.observe(process, leaf);
        } catch (RuntimeException | Error failure) {
            try {
                cleanup = JobProcessExitMonitor.observeHandle(process, leaf);
            } catch (RuntimeException | Error fallbackFailure) {
                failure.addSuppressed(fallbackFailure);
            }
            throw failure;
        } finally {
            cleanup =
                    cleanup.whenComplete(
                            (clean, error) -> {
                                if (WINDOWS) {
                                    removeArgs(process);
                                }
                                directory.release(intent, Boolean.TRUE.equals(clean));
                            });
        }
        directory.started(intent, process);
        SupplierWithException<InputStream, IOException> replies =
                WINDOWS ? listenForWindowsReply(process) : process::getInputStream;
        writeSettings(config, leaf, session, process.getOutputStream());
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
                        JobProcessDirectory.SESSION + session,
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
