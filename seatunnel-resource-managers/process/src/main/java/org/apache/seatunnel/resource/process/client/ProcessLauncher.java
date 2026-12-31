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

package org.apache.seatunnel.resource.process.client;

import org.apache.seatunnel.common.utils.function.SupplierWithException;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.resource.process.config.ProcessConfig;
import org.apache.seatunnel.resource.process.config.ProcessSpecification;
import org.apache.seatunnel.resource.process.ipc.transport.JobProcessReplies;
import org.apache.seatunnel.resource.process.worker.executor.TaskExecutorMain;

import com.hazelcast.internal.serialization.InternalSerializationService;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Builds a child JVM command and transfers only its task settings over the inherited pipe. */
public final class ProcessLauncher {
    private final EngineConfig config;
    private final InternalSerializationService serializer;
    private final int workerPort;

    public ProcessLauncher(
            EngineConfig config, InternalSerializationService serializer, int workerPort) {
        this.config = config;
        this.serializer = serializer;
        this.workerPort = workerPort;
    }

    /**
     * Starts one dedicated process and prepares its return channel before sending task settings.
     * Bootstrap failure terminates the child before control returns to the driver.
     *
     * @param spec job identity, heap, lease deadline and optional delegated cgroup
     * @return unbound process handle ready for watch registration
     * @throws IOException if process creation or bootstrap fails
     */
    public TaskExecutorProcess launch(ProcessSpecification spec) throws IOException {
        ProcessBuilder builder = command(spec);
        long jobId = spec.getJobId();
        Optional<JobProcessCgroup> groups = spec.getGroups();
        Optional<Path> leaf = Optional.empty();
        if (groups.isPresent()) {
            leaf = Optional.of(groups.get().prepare(jobId));
        }
        Process process;
        try {
            if (leaf.isPresent()) {
                process = JobProcessReplies.start(builder, leaf.get());
            } else {
                process = JobProcessReplies.start(builder);
            }
        } catch (IOException | RuntimeException | Error failure) {
            leaf.ifPresent(path -> groups.orElseThrow().release(jobId, path));
            throw failure;
        }
        // The exit barrier covers failed bootstrap, intentional shutdown and unexpected exit.
        Optional<Path> assigned = leaf;
        CompletableFuture<Void> terminated =
                new CompletableFuture<>(
                        ProcessWatch.observeExit(process)
                                .thenAcceptAsync(
                                        ignored ->
                                                assigned.ifPresent(
                                                        path ->
                                                                groups.orElseThrow()
                                                                        .release(jobId, path)),
                                        CompletableFuture.EXECUTOR));
        try {
            SupplierWithException<InputStream, IOException> replies =
                    JobProcessReplies.worker(process);
            DataOutputStream bootstrap = new DataOutputStream(process.getOutputStream());
            bootstrap.writeLong(jobId);
            bootstrap.writeLong(spec.getHaltMillis());
            bootstrap.writeBoolean(assigned.isPresent());
            if (assigned.isPresent()) {
                bootstrap.writeUTF(assigned.get().toString());
            }
            ProcessConfig.writeSettings(config, bootstrap);
            spec.getIpc().write(bootstrap);
            bootstrap.flush();
            return new TaskExecutorProcess(
                    process,
                    serializer,
                    replies,
                    spec.getMemoryMb() * 1024L * 1024L,
                    terminated,
                    spec.getIpc());
        } catch (IOException | RuntimeException | Error failure) {
            try {
                process.destroyForcibly();
                terminated.join();
            } catch (RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /**
     * Uses the worker classpath and a unique log file name. Copies only the system properties
     * needed for the task runtime and logging.
     */
    private ProcessBuilder command(WorkerSpecification spec) {
        String logName = "worker-process-" + workerPort + "-" + UUID.randomUUID();
        ProcessBuilder builder =
                new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Xmx" + spec.getMemoryMb() + "m",
                        "-XX:+ExitOnOutOfMemoryError",
                        "-Dseatunnel.logs.file_name=" + logName,
                        "-cp",
                        System.getProperty("java.class.path"),
                        TaskExecutorMain.class.getName());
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
}
