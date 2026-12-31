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
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.process.ProcessGeneration.Deployment;
import org.apache.seatunnel.engine.server.process.ProcessGeneration.RetainedExecution;
import org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel;
import org.apache.seatunnel.engine.server.process.ipc.TaskIpc;
import org.apache.seatunnel.engine.server.process.launcher.ProcessLauncher;
import org.apache.seatunnel.engine.server.process.lease.OwnershipClient;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.InternalSerializationService;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Semaphore;

/** Parent-side handle for a launched child and its task groups. */
@Slf4j
final class JobProcess {
    final long jobId;
    final OwnershipClient ownership;
    final JobProcessMetrics.Live liveMetrics = new JobProcessMetrics.Live();
    final ProcessGeneration generation;
    final Map<TaskGroupLocation, Deployment> groups;
    /** FINISHED task groups kept reachable for late checkpoint callbacks until clean(). */
    final Map<TaskGroupLocation, RetainedExecution> retained = new HashMap<>();
    /** True once stop() has been committed for this generation; blocks new attachments. */
    boolean draining;
    // Even a rejected final deployment (no terminal report) must finish cleanup.
    TaskGroupLocation lastGroup;
    Long lastExecutionId;
    TaskExecutionState finalState;
    // A terminal receipt already has a notifier. Exit only opens its writer fence.
    JobProcessMetrics.Terminal finalReceipt;
    // Startup ends at the first acknowledged deployment, not at ProcessBuilder.start().
    long readyAt;
    final Path leaf;
    final Process process;
    final CompletionStage<Boolean> cleanup;
    final JobProcessChannel channel;
    final TaskIpc commands;
    // Bound concurrent checkpoint callback fan-out to the channel's reserved checkpoint
    // capacity so bursts wait cleanly instead of failing with channel overload.
    final Semaphore checkpointCallbacks =
            new Semaphore(JobProcessChannel.RESERVED_CHECKPOINT_PENDING);

    JobProcess(
            ProcessGeneration pending,
            InternalSerializationService serializer,
            SupplierWithException<InputStream, IOException> replies,
            OwnershipClient ownership) {
        this.generation = pending;
        this.groups = pending.groups;
        this.jobId = pending.jobId;
        this.ownership = ownership;
        ProcessLauncher launcher = pending.driver;
        leaf = launcher.leaf();
        process = launcher.process();
        cleanup = launcher.cleanup();
        channel =
                new JobProcessChannel(
                        serializer, replies, process.getOutputStream(), launcher::disconnected);
        commands = new TaskIpc(channel);
    }

    void start(Address worker, JobProcessChannel.Handler handler) throws IOException {
        channel.start(handler);
        int accepted =
                channel.<Integer>request("ready", generation.session, generation.frameOffer).join();
        if (accepted > generation.frameOffer) {
            throw new IOException("Job " + jobId + " exceeded its IPC reservation");
        }
        channel.negotiate(accepted);
        log.info("Worker {} launched job {} JVM {}", worker, jobId, process.pid());
    }
}
