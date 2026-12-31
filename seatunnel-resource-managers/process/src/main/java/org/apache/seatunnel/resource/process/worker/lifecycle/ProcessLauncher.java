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

import org.apache.seatunnel.common.utils.function.SupplierWithException;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.resource.process.cgroup.CgroupManager;
import org.apache.seatunnel.resource.process.cgroup.JobProcessCgroup;
import org.apache.seatunnel.resource.process.config.ProcessConfig;
import org.apache.seatunnel.resource.process.config.ProcessSpecification;
import org.apache.seatunnel.resource.process.ipc.transport.JobProcessReplies;
import org.apache.seatunnel.resource.process.worker.executor.TaskExecutorMain;

import com.hazelcast.internal.serialization.InternalSerializationService;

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
    private final Optional<CgroupManager> groups;

    public ProcessLauncher(
            EngineConfig config,
            InternalSerializationService serializer,
            int workerPort,
            Optional<CgroupManager> groups) {
        this.groups = groups;
        this.config = config;
        this.serializer = serializer;
        this.workerPort = workerPort;
    }

    /**
     * Starts one dedicated process and prepares its return channel before sending task settings.
     * Bootstrap failure terminates the child before control returns to the driver.
     *
     * @param spec job identity, heap, lease deadline and IPC settings
     * @return unbound process handle ready for watch registration
     * @throws IOException if process creation or bootstrap fails
     */
    public TaskExecutorProcess launch(ProcessSpecification spec) throws IOException {
        ProcessBuilder builder = command(spec);
        Optional<JobProcessCgroup> group =
                groups.isPresent()
                        ? Optional.of(groups.get().prepare(spec.getJobId()))
                        : Optional.empty();
        Optional<Path> leaf = group.map(JobProcessCgroup::path);
        Process process;
        try {
            process =
                    leaf.isPresent()
                            ? JobProcessReplies.start(builder, leaf.get())
                            : JobProcessReplies.start(builder);
        } catch (IOException | RuntimeException | Error failure) {
            group.ifPresent(JobProcessCgroup::close);
            throw failure;
        }

        // Arm observation before writing the bootstrap. Only a confirmed exit can release the leaf.
        CompletableFuture<Void> terminated = ProcessExitObserver.observe(process);
        if (group.isPresent()) {
            // Never block the OS process reaper while descendants leave the cgroup.
            terminated =
                    new CompletableFuture<>(
                            terminated.thenRunAsync(
                                    group.get()::close, CompletableFuture.EXECUTOR));
        }
        try {
            SupplierWithException<InputStream, IOException> replies =
                    JobProcessReplies.worker(process);
            ProcessConfig.write(process.getOutputStream(), spec, leaf, config);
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
