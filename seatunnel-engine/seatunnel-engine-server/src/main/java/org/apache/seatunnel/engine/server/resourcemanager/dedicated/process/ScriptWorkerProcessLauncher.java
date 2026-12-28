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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated.process;

import org.apache.seatunnel.api.annotation.Experimental;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Starts a child worker through the installation's cluster script.
 *
 * <p>The command is derived from the agent's own installation, never from the request: the request
 * only names the worker and its numeric requirements. The memory plan is passed through the cluster
 * script's {@code -DJvmOption} hook, which the script appends after the installation's {@code
 * jvm_worker_options}; the child therefore honours the plan even when that file carries its own
 * heap or metaspace limits. Identity and slot count travel as environment variables for the child's
 * registration.
 */
@Experimental
public final class ScriptWorkerProcessLauncher implements WorkerProcessLauncher {

    /** Environment variable read by the child worker to report the job that owns it. */
    public static final String OWNER_JOB_ENV = "ST_DEDICATED_OWNER_JOB_ID";

    /** Environment variable read by the child worker to report its platform identity. */
    public static final String RESOURCE_ID_ENV = "ST_DEDICATED_RESOURCE_ID";

    /** Environment variable read by the child worker to expose a fixed slot count. */
    public static final String SLOTS_ENV = "ST_DEDICATED_SLOTS";

    /**
     * Environment variable carrying the inbound engine RPC port assigned by the agent.
     *
     * <p>Several children share one host, so they cannot all use the port in the machine's {@code
     * seatunnel.yaml}. {@code 0} asks the operating system for a free port.
     */
    public static final String RPC_PORT_ENV = "ST_DEDICATED_RPC_PORT";

    private static final long DESTROY_GRACE_SECONDS = 5L;

    private final Path seatunnelHome;
    private final Map<String, String> extraEnvironment;

    /**
     * Creates the launcher.
     *
     * @param seatunnelHome installation directory that contains {@code bin/seatunnel-cluster.sh}
     * @param extraEnvironment additional environment entries, may be empty
     */
    public ScriptWorkerProcessLauncher(Path seatunnelHome, Map<String, String> extraEnvironment) {
        this.seatunnelHome = Objects.requireNonNull(seatunnelHome, "seatunnelHome");
        this.extraEnvironment =
                extraEnvironment == null
                        ? Collections.emptyMap()
                        : Collections.unmodifiableMap(extraEnvironment);
    }

    @Override
    public LaunchedWorkerProcess launch(
            WorkerLaunchRequest request, Path stdoutFile, Path stderrFile) throws IOException {
        Path script = seatunnelHome.resolve("bin").resolve("seatunnel-cluster.sh");
        if (!Files.isRegularFile(script)) {
            throw new IOException("No cluster script found at " + script);
        }
        WorkerJvmMemoryPlan memoryPlan = WorkerJvmMemoryPlan.of(request.getMemoryMb());

        List<String> command = new ArrayList<>();
        command.add(script.toString());
        command.add("-r");
        command.add("worker");
        // The script appends this after config/jvm_worker_options, so the plan wins over any
        // heap or metaspace limit an installation carries in that file.
        command.add(
                "-DJvmOption=" + String.join(" ", memoryPlan.jvmArguments(request.getCpuCores())));

        ProcessBuilder builder = new ProcessBuilder(command);
        builder.directory(seatunnelHome.toFile());
        builder.redirectOutput(ProcessBuilder.Redirect.to(stdoutFile.toFile()));
        builder.redirectError(ProcessBuilder.Redirect.to(stderrFile.toFile()));

        Map<String, String> environment = builder.environment();
        environment.putAll(extraEnvironment);
        environment.put(OWNER_JOB_ENV, Long.toString(request.getJobId()));
        environment.put(RESOURCE_ID_ENV, request.getResourceId());
        environment.put(SLOTS_ENV, Integer.toString(request.getSlots()));
        environment.put(RPC_PORT_ENV, Integer.toString(request.getRpcPort()));

        return new ProcessHandle(builder.start(), request.getResourceId());
    }

    private static final class ProcessHandle implements LaunchedWorkerProcess {

        private final Process process;
        private final String resourceId;

        private ProcessHandle(Process process, String resourceId) {
            this.process = process;
            this.resourceId = resourceId;
        }

        @Override
        public long pid() {
            return process.pid();
        }

        @Override
        public boolean isAlive() {
            return process.isAlive();
        }

        @Override
        public void destroy() {
            process.destroy();
            try {
                if (!process.waitFor(DESTROY_GRACE_SECONDS, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                process.destroyForcibly();
            }
        }

        @Override
        public String toString() {
            return "WorkerProcess(" + resourceId + ", pid=" + pid() + ")";
        }
    }
}
