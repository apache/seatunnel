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
import java.lang.management.ManagementFactory;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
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

    private static final List<String> REQUIRED_PROPERTIES =
            List.of(
                    "file.encoding",
                    "seatunnel.config",
                    "SEATUNNEL_HOME",
                    "seatunnel.home",
                    "log4j2.configurationFile",
                    "seatunnel.logs.path");

    private ProcessBuilder command(int heapMb, int port, long haltMillis) {
        List<String> args = new ArrayList<>();
        args.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        args.addAll(inheritedJvmArgs(ManagementFactory.getRuntimeMXBean().getInputArguments()));
        for (String key : REQUIRED_PROPERTIES) {
            String value = System.getProperty(key);
            if (value != null) {
                args.add("-D" + key + "=" + value);
            }
        }
        args.add("-Xmx" + heapMb + "m");
        args.add("-XX:+ExitOnOutOfMemoryError");
        args.add(JobProcessDirectory.SESSION + session);
        args.add("-Dseatunnel.logs.file_name=worker-process-" + port + "-" + jobId);
        args.add("-cp");
        args.add(
                System.getProperty(
                        "surefire.real.class.path", System.getProperty("java.class.path")));
        args.add(JobProcessRunner.class.getName());
        args.add(Long.toString(jobId));
        args.add(Long.toString(haltMillis));
        ProcessBuilder builder = new ProcessBuilder(args);
        builder.redirectError(ProcessBuilder.Redirect.INHERIT);
        return builder;
    }

    public static List<String> inheritedJvmArgs(List<String> inputArguments) {
        List<String> forwarded = new ArrayList<>();
        for (int i = 0; i < inputArguments.size(); i++) {
            String arg = inputArguments.get(i);
            if (arg == null || arg.isEmpty()) {
                continue;
            }
            if (isTwoTokenModuleOption(arg)) {
                if (i + 1 < inputArguments.size()) {
                    forwarded.add(arg);
                    forwarded.add(inputArguments.get(++i));
                }
                continue;
            }
            if (isSingleTokenModuleOption(arg)) {
                forwarded.add(arg);
                continue;
            }
            if (arg.startsWith("-D") && shouldForwardSystemProperty(arg)) {
                forwarded.add(arg);
            }
        }
        return forwarded;
    }

    private static boolean isTwoTokenModuleOption(String arg) {
        return "--add-opens".equals(arg)
                || "--add-exports".equals(arg)
                || "--add-reads".equals(arg);
    }

    private static boolean isSingleTokenModuleOption(String arg) {
        return arg.startsWith("--add-opens=")
                || arg.startsWith("--add-exports=")
                || arg.startsWith("--add-reads=");
    }

    private static boolean shouldForwardSystemProperty(String arg) {
        int eq = arg.indexOf('=');
        String key = eq >= 0 ? arg.substring(2, eq) : arg.substring(2);
        if (key.isEmpty()) {
            return false;
        }
        return !"seatunnel.job.process.session".equals(key)
                && !"seatunnel.logs.file_name".equals(key)
                && !"java.class.path".equals(key)
                && !"surefire.real.class.path".equals(key)
                && !"surefire.test.class.path".equals(key)
                && !"basedir".equals(key)
                && !"localRepository".equals(key)
                && !"com.sun.management.jmxremote".equals(key)
                && !key.startsWith("com.sun.management.jmxremote.")
                && !REQUIRED_PROPERTIES.contains(key);
    }

    @FunctionalInterface
    public interface MemoryCheck {
        void verify() throws IOException;
    }
}
