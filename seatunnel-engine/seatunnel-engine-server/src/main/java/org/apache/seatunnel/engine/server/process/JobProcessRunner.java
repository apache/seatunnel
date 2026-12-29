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

import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.TaskServices;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.spi.impl.operationservice.OperationAccessor;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;

/**
 * Runs one job's task groups without starting a Hazelcast member. Only the parent invokes cluster
 * operations. The child's serialization service discovers the existing serializer hooks.
 */
public final class JobProcessRunner implements CounterStateStore<String> {
    final JobProcessChannel channel;
    // Budget for a full frame, decoded state and nested RPCs per reader. Restores and
    // snapshots must progress independently when different pipelines share the child.
    private static final int CONCURRENT_READERS =
            (int)
                    Math.max(
                            1,
                            Math.min(
                                    8,
                                    Runtime.getRuntime().maxMemory()
                                            / (4L * JobProcessChannel.MAX_FRAME)));
    private final Semaphore restores = new Semaphore(CONCURRENT_READERS);
    private final Semaphore snapshots = new Semaphore(CONCURRENT_READERS, true);
    private final long jobId;
    private final String leaf;
    private final TaskExecutionService tasks;
    private final TaskServices services;

    public TaskExecutionContext createExecutionContext(
            Task task, TaskExecutionService taskExecutionService) {
        return new ProcessTaskExecutionContext(task, taskExecutionService, channel);
    }

    public boolean tryAcquireRestorePermit() {
        return restores.tryAcquire();
    }

    public void releaseRestorePermit() {
        restores.release();
    }

    /**
     * Bound the live reader states before serialization. The outbound frame limit alone cannot
     * bound snapshots already waiting to encode their ACK. Run only on an async task thread.
     */
    public void runReaderSnapshot(Runnable snapshot) {
        try {
            snapshots.acquire();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted waiting for reader snapshot", interrupted);
        }
        try {
            snapshot.run();
        } finally {
            snapshots.release();
        }
    }

    public SeaTunnelMetricsContext loadMetrics(TaskLocation location) {
        return channel.<SeaTunnelMetricsContext>request("metrics", location).join();
    }

    public void reportTaskStatus(TaskExecutionState state) {
        channel.request("status", state).join();
    }

    public CompletableFuture<Object> reportTaskStatusAsync(TaskExecutionState state) {
        return channel.request("status", state);
    }

    /**
     * A non-null terminal state seals one execution on the Worker. Metrics use the ordinary byte
     * budget even when terminal, keeping cancellation and lease traffic independent.
     */
    public void reportMetricsSnapshot(
            Map<TaskLocation, SeaTunnelMetricsContext> snapshot,
            Map<TaskLocation, String> names,
            Map<TaskGroupLocation, Long> executions,
            TaskExecutionState terminal) {
        String command = terminal == null ? "report" : JobProcessChannel.TERMINAL;
        channel.request(command, snapshot, names, executions, terminal).join();
    }

    public void reportEvent(Event event) {
        channel.request("event", event).join();
    }

    public void closeChannel() {
        channel.close();
    }

    /**
     * Send only settings used by task execution. Keep credentials and cluster config out of IPC.
     */
    static void writeSettings(EngineConfig config, Path leaf, OutputStream stream)
            throws IOException {
        DataOutputStream out = new DataOutputStream(stream);
        out.writeUTF(leaf == null ? "" : leaf.toString());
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

    private static SeaTunnelConfig readSettings(DataInputStream in) throws IOException {
        SeaTunnelConfig settings = new SeaTunnelConfig();
        EngineConfig config = settings.getEngineConfig();
        config.setTaskExecutionThreadShareMode(ThreadShareMode.valueOf(in.readUTF()));
        config.setTimerFlushPoolSize(in.readInt());
        config.setJobMetricsBackupInterval(in.readInt());
        config.setClassloaderCacheMode(in.readBoolean());
        config.setStainTraceEnabled(in.readBoolean());
        config.setStainTraceSampleRate(in.readInt());
        config.setStainTraceMaxTracesPerSecondPerWorker(in.readInt());
        config.setStainTraceMaxEntriesPerTrace(in.readInt());
        config.setStainTracePropagateToAllSplits(in.readBoolean());
        return settings;
    }

    private JobProcessRunner(
            long jobId, InternalSerializationService serializer, OutputStream replies)
            throws IOException {
        this.jobId = jobId;
        DataInputStream requests = new DataInputStream(System.in);
        leaf = requests.readUTF();
        SeaTunnelConfig config = readSettings(requests);
        // A killed worker cannot reap connector helpers. Only the job's own leaf may be killed.
        channel = new JobProcessChannel(serializer, requests, replies, failure -> halt());
        System.setIn(InputStream.nullInputStream());
        tasks = new TaskExecutionService(this, config, serializer);
        services =
                new TaskServices() {
                    @Override
                    public TaskExecutionService getTaskExecutionService() {
                        return tasks;
                    }

                    @Override
                    public boolean taskIsEnded(TaskGroupLocation location) {
                        return channel.<Boolean>request("ended", location).join();
                    }

                    @Override
                    public boolean acceptsFinalBarrier(
                            TaskGroupLocation location, long executionId, long timestamp) {
                        return channel.<Boolean>request(
                                        JobProcessChannel.FINAL_BARRIER,
                                        location,
                                        executionId,
                                        timestamp)
                                .join();
                    }
                };
    }

    private void halt() {
        try {
            if (!leaf.isEmpty()) {
                JobProcessCgroup.killOwnGroup(Path.of(leaf), jobId);
            }
        } finally {
            Runtime.getRuntime().halt(1);
        }
    }

    /** Keep Java logging on stderr as well as native launcher diagnostics. */
    public static void main(String[] args) throws Exception {
        System.setOut(System.err);
        InternalSerializationService serializer =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        OutputStream replies = JobProcessReplies.child();
        JobProcessRunner runtime =
                new JobProcessRunner(Long.parseLong(args[0]), serializer, replies);
        JobProcessLease.start(runtime.channel, Long.parseLong(args[1]), runtime::halt);
        runtime.channel.start(runtime::handle);
        runtime.tasks.start();
        new CountDownLatch(1).await();
    }

    @Override
    public boolean initializeIfAbsent(String key, long value) {
        return channel.<Boolean>request("initialize", key, value).join();
    }

    @Override
    public Long get(String key) {
        return channel.<Long>request("get", key).join();
    }

    @Override
    public Long incrementAndGet(String key) {
        return addAndGet(key, 1);
    }

    @Override
    public Long addAndGet(String key, long delta) {
        return channel.<Long>request("add", key, delta).join();
    }

    @Override
    public void set(String key, long value) {
        channel.request("set", key, value).join();
    }

    @Override
    public void remove(String key) {
        channel.request("remove", key).join();
    }

    /**
     * Handles parent-to-child IPC commands for this single-job JVM:
     *
     * <ul>
     *   <li>{@code shutdown} (control pool): requests graceful JVM exit so shutdown hooks run;
     *       abrupt parent EOF still halts via {@link #halt()}.
     *   <li>{@code deploy} (handler pool): verifies {@link #jobId} and live lease before delegating
     *       to {@link TaskExecutionService#deployTask}.
     *   <li>{@code invoke} (handler pool): verifies {@link #jobId}, binds local service and caller
     *       address, and runs the forwarded {@link TracingOperation}.
     *   <li>{@code checkpoint-callback} runs the same validated invocation on a bounded pool so
     *       completion bursts leave ordinary handlers available for nested requests.
     *   <li>{@code cancel} (control pool): cancels only the matching {@code executionId} so a late
     *       cancel cannot hit a replacement deployment at the same {@link TaskGroupLocation}.
     *   <li>{@code clean} (handler pool): removes the finished task group context from the child's
     *       {@code finishedExecutionContexts}.
     * </ul>
     */
    private Object handle(String command, ObjectDataInput input) throws Exception {
        switch (command) {
            case "shutdown":
                // Only this dedicated JVM exits. Parent loss still halts immediately on EOF.
                System.exit(0);
                return null;
            case "deploy":
                TaskGroupImmutableInformation info = input.readObject();
                if (info.getJobId() != jobId || info.getTaskGroupLocation().getJobId() != jobId) {
                    throw new IOException("Unexpected task group for job " + jobId);
                }
                JobProcessLease.check();
                return tasks.deployTask(info);
            case JobProcessChannel.CHECKPOINT_CALLBACK:
            case "invoke":
                TracingOperation operation = input.readObject();
                if (!operation.targetsJob(jobId)) {
                    throw new IOException("Unexpected operation for job " + jobId);
                }
                operation.setService(services);
                OperationAccessor.setCallerAddress(operation, input.readObject());
                operation.run();
                return operation.getResponse();
            case "cancel":
                tasks.cancelTaskGroup(input.readObject(), input.<Long>readObject());
                return null;
            case "clean":
                tasks.notifyCleanTaskGroupContext(input.readObject());
                return null;
            default:
                throw new IOException("Unknown task command " + command);
        }
    }
}
