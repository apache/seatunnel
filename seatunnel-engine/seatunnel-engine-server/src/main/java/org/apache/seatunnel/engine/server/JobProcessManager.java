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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.common.utils.function.SupplierWithException;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeAfterCheckpointOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeBeforeCheckpointOperation;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupAddressOperation;
import org.apache.seatunnel.engine.server.task.operation.ReportMetricsOperation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.engine.server.task.operation.source.CloseIdleReaderOperation;
import org.apache.seatunnel.engine.server.task.operation.source.LastCheckpointNotifyOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

/**
 * A worker owns at most one live process per job. Only this side has a NodeEngine. All ownership
 * changes are serialized, but blocking operations execute outside the registry lock.
 */
@Slf4j
final class JobProcessManager implements AutoCloseable {
    // Only the task-to-master operations used by the task runtime may cross this boundary.
    private static final Set<Class<?>> MASTER_OPERATIONS =
            Set.of(
                    TaskAcknowledgeOperation.class,
                    TaskReportStatusOperation.class,
                    CheckpointErrorReportOperation.class,
                    TriggerSchemaChangeAfterCheckpointOperation.class,
                    TriggerSchemaChangeBeforeCheckpointOperation.class,
                    GetTaskGroupAddressOperation.class,
                    CloseIdleReaderOperation.class,
                    LastCheckpointNotifyOperation.class);
    private final Map<Long, Child> children = new HashMap<>();
    private final TaskExecutionService owner;
    private final NodeEngineImpl node;
    private final EngineStateStores stores;
    private final EngineConfig config;
    private final Executor executor;
    private final JobProcessCgroup limits;
    private boolean stopped;

    JobProcessManager(
            TaskExecutionService owner,
            EngineConfig config,
            EngineStateStores stores,
            Executor executor,
            JobProcessCgroup limits) {
        this.limits = limits;
        this.owner = owner;
        this.node = owner.getNodeEngine();
        this.stores = stores;
        this.config = config;
        this.executor = executor;
    }

    /**
     * Reserve once per location. Duplicate deploys and concurrent cancels observe the same result.
     */
    TaskDeployState deploy(TaskGroupImmutableInformation info) {
        TaskGroupLocation location = info.getTaskGroupLocation();
        Child child;
        Deployment deployment = new Deployment(info.getExecutionId());
        Deployment previous;
        synchronized (this) {
            if (stopped || location.getJobId() != info.getJobId()) {
                return TaskDeployState.failed(
                        new IllegalStateException("Cannot deploy " + location));
            }
            child = children.get(info.getJobId());
            if (child != null && (child.groups.isEmpty() || !child.process.isAlive())) {
                return TaskDeployState.failed(
                        new IllegalStateException("Previous process is exiting for " + location));
            }
            if (child == null) {
                if (children.size() >= config.getJobProcessLimit()) {
                    return TaskDeployState.failed(
                            new IllegalStateException(
                                    "Worker job-process-limit reached for " + location));
                }
                try {
                    child = new Child(info.getJobId());
                } catch (IOException e) {
                    return TaskDeployState.failed(e);
                }
                children.put(info.getJobId(), child);
                child.start();
            }
            previous = child.groups.putIfAbsent(location, deployment);
        }
        if (previous != null) {
            return previous.result.join();
        }
        TaskDeployState result;
        try {
            result = child.channel.<TaskDeployState>request("deploy", info).join();
        } catch (CompletionException e) {
            // A lost reply does not prove that the child rejected the deployment. Keep the
            // reservation until the exit callback has fenced every writer in this generation.
            child.channel.close();
            result = TaskDeployState.failed(e);
            deployment.result.complete(result);
            return result;
        }
        if (!result.isSuccess()) {
            release(child, location, deployment, null);
        }
        deployment.result.complete(result);
        return result;
    }

    /**
     * The master skips cancellation when this returns false. A reserved group can already be
     * writing before the deploy reply, and the last group's descendants can outlive its JVM. Only
     * the exit callback may clear that final reservation after successful cleanup.
     */
    synchronized boolean active(TaskGroupLocation location) {
        Child child = children.get(location.getJobId());
        return child != null
                && (child.groups.containsKey(location) || location.equals(child.lastGroup));
    }

    void invoke(TaskLocation target, TracingOperation operation) {
        Child child = lookup(target.getTaskGroupLocation());
        if (child == null) {
            throw new IllegalStateException("No process for " + target);
        }
        child.channel.request("invoke", operation, operation.getCallerAddress()).join();
    }

    /** Never send a cancel ahead of a deploy, or redirect it to a replacement child. */
    void cancel(TaskGroupLocation location) {
        Child child;
        Deployment deployment;
        synchronized (this) {
            child = lookup(location);
            deployment = child == null ? null : child.groups.get(location);
        }
        if (deployment == null) {
            return;
        }
        // Deployment may itself be waiting for a worker callback. Do not block the Hazelcast
        // operation thread while waiting for the acknowledgement.
        deployment.result.thenAccept(
                result -> {
                    synchronized (this) {
                        if (!result.isSuccess()
                                || lookup(location) != child
                                || child.groups.get(location) != deployment
                                || !child.process.isAlive()) {
                            return;
                        }
                    }
                    child.channel
                            .request("cancel", location, deployment.executionId)
                            .whenComplete(
                                    (ignored, error) -> {
                                        if (error != null) {
                                            // The master is now waiting for a terminal report.
                                            // Fence this generation if delivery is uncertain.
                                            child.channel.close();
                                        }
                                    });
                });
    }

    void clean(TaskGroupLocation location) {
        Child child;
        synchronized (this) {
            child = lookup(location);
            if (child == null || child.lastGroup != null || child.groups.containsKey(location)) {
                return;
            }
        }
        child.channel.request("clean", location).join();
    }

    @Override
    public void close() {
        List<Child> remaining;
        synchronized (this) {
            stopped = true;
            // Keep ownership visible to concurrent probes until each exit is confirmed.
            remaining = new ArrayList<>(children.values());
        }
        remaining.forEach(Child::stop);
    }

    private synchronized Child lookup(TaskGroupLocation location) {
        return children.get(location.getJobId());
    }

    /** A callback from an old process must never release a replacement's groups. */
    private void release(
            Child child,
            TaskGroupLocation group,
            Deployment deployment,
            TaskExecutionState terminal) {
        boolean last;
        synchronized (this) {
            if (stopped
                    || children.get(child.jobId) != child
                    || !child.groups.remove(group, deployment)) {
                return;
            }
            last = child.groups.isEmpty();
            if (last) {
                // A bounded stop may time out or be interrupted. The exit callback owns the
                // reservation and final notification even when stop returns before OS exit.
                child.lastGroup = group;
                child.finalState = terminal;
            }
        }
        if (last) {
            child.stop();
        } else if (terminal != null) {
            owner.notifyTaskStatusToMaster(group, terminal);
        }
    }

    /** Only report failures after the OS has confirmed the old process can no longer write. */
    private void exited(Child child) {
        List<TaskGroupLocation> lost;
        synchronized (this) {
            if (!children.remove(child.jobId, child) || stopped) {
                return;
            }
            lost = new ArrayList<>(child.groups.keySet());
        }
        child.channel.close();
        if (child.finalState != null) {
            owner.notifyTaskStatusToMaster(
                    child.finalState.getTaskGroupLocation(), child.finalState);
        }
        if (lost.isEmpty()) {
            return;
        }
        String reason =
                "Job "
                        + child.jobId
                        + " JVM "
                        + child.process.pid()
                        + " exited with code "
                        + child.process.exitValue();
        log.warn("{} with {} active groups", reason, lost.size());
        for (TaskGroupLocation group : lost) {
            executor.execute(
                    () ->
                            owner.notifyTaskStatusToMaster(
                                    group,
                                    new TaskExecutionState(group, ExecutionState.FAILED, reason)));
        }
    }

    /**
     * Publish the last child snapshots without ever blocking the Hazelcast metrics collector on
     * IPC.
     */
    void provideMetrics(MetricDescriptor descriptor, MetricsCollectionContext context) {
        List<Child> current;
        synchronized (this) {
            current = new ArrayList<>(children.values());
        }
        for (Child child : current) {
            child.metrics.forEach(
                    (location, value) -> {
                        TaskGroupLocation group = location.getTaskGroupLocation();
                        String taskName = child.taskNames.get(location);
                        if (taskName != null) {
                            value.provideDynamicMetrics(
                                    descriptor
                                            .copy()
                                            .withTag(
                                                    MetricTags.TASK_GROUP_LOCATION,
                                                    group.toString())
                                            .withTag(
                                                    MetricTags.JOB_ID,
                                                    String.valueOf(location.getJobId()))
                                            .withTag(
                                                    MetricTags.PIPELINE_ID,
                                                    String.valueOf(location.getPipelineId()))
                                            .withTag(
                                                    MetricTags.TASK_GROUP_ID,
                                                    String.valueOf(group.getTaskGroupId()))
                                            .withTag(
                                                    MetricTags.TASK_ID,
                                                    String.valueOf(location.getTaskID()))
                                            .withTag(MetricTags.TASK_NAME, taskName),
                                    context);
                        }
                    });
        }
    }

    /** A location may be reused after restore while another pipeline keeps this JVM alive. */
    private static final class Deployment {
        private final long executionId;
        private final CompletableFuture<TaskDeployState> result = new CompletableFuture<>();

        Deployment(long executionId) {
            this.executionId = executionId;
        }
    }

    /** A process and its channel form one generation. Groups are guarded by the manager lock. */
    private final class Child {
        private final long jobId;
        private volatile Map<TaskLocation, SeaTunnelMetricsContext> metrics = Map.of();
        private volatile Map<TaskLocation, String> taskNames = Map.of();
        private final Map<TaskGroupLocation, Deployment> groups = new HashMap<>();
        // Even a rejected final deployment (no terminal report) must finish cleanup.
        private TaskGroupLocation lastGroup;
        private TaskExecutionState finalState;
        private final Process process;
        private volatile boolean stopping;
        private final CompletionStage<Boolean> terminated;
        private final JobProcessChannel channel;

        Child(long jobId) throws IOException {
            this.jobId = jobId;
            ProcessBuilder builder =
                    new ProcessBuilder(
                            Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                            "-Xmx" + config.getJobProcessHeapMb() + "m",
                            "-XX:+ExitOnOutOfMemoryError",
                            "-Dseatunnel.logs.file_name=worker-process-"
                                    + node.getThisAddress().getPort()
                                    + "-"
                                    + jobId,
                            "-cp",
                            System.getProperty(
                                    "surefire.real.class.path",
                                    System.getProperty("java.class.path")),
                            JobProcessMain.class.getName(),
                            Long.toString(jobId));
            for (String key :
                    List.of(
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
            Path leaf = limits == null ? null : limits.prepare(jobId);
            try {
                JobProcessReplies.configure(builder, leaf);
                process = builder.start();
            } catch (IOException | RuntimeException e) {
                if (leaf != null) {
                    JobProcessCgroup.remove(leaf);
                }
                throw e;
            }
            // Both normal release and crash recovery must wait for connector descendants to exit.
            terminated =
                    process.onExit()
                            .thenApply(ignored -> leaf == null || JobProcessCgroup.remove(leaf));
            SupplierWithException<InputStream, IOException> replies;
            try {
                replies = JobProcessReplies.worker(process);
                JobProcessMain.writeSettings(config, process.getOutputStream());
            } catch (IOException | RuntimeException error) {
                process.destroyForcibly();
                throw error;
            }
            channel =
                    new JobProcessChannel(
                            (InternalSerializationService) node.getSerializationService(),
                            replies,
                            process.getOutputStream(),
                            failure -> {
                                if (!stopping && process.isAlive()) {
                                    log.warn(
                                            "Closing job {} JVM {} after channel loss",
                                            jobId,
                                            process.pid(),
                                            failure);
                                    process.destroyForcibly();
                                }
                            });
        }

        void start() {
            terminated.whenCompleteAsync(
                    (clean, error) -> {
                        if (Boolean.TRUE.equals(clean)) {
                            exited(this);
                        } else {
                            channel.close();
                            log.error(
                                    "Cannot confirm cleanup for job {} PID {}. Retaining worker capacity and blocking redeployment until operator intervention",
                                    jobId,
                                    process.pid(),
                                    error);
                        }
                    },
                    executor);
            channel.start(this::handle);
            log.info(
                    "Worker {} launched job {} JVM {}",
                    node.getThisAddress(),
                    jobId,
                    process.pid());
        }

        void stop() {
            // destroy() also closes the pipes. The reader must not mistake that EOF for a
            // crash and forcibly kill a JVM that is still running its shutdown hooks.
            stopping = true;
            process.destroy();
            try {
                if (!process.waitFor(3, TimeUnit.SECONDS)) {
                    process.destroyForcibly().waitFor(3, TimeUnit.SECONDS);
                }
            } catch (InterruptedException e) {
                process.destroyForcibly();
                Thread.currentThread().interrupt();
            } finally {
                channel.close();
            }
            if (!process.isAlive()) {
                // During worker shutdown the executor may be stopped as soon as close returns.
                boolean clean = terminated.toCompletableFuture().join();
                synchronized (JobProcessManager.this) {
                    if (stopped && clean) {
                        children.remove(jobId, this);
                    }
                }
            }
        }

        private Object handle(String command, ObjectDataInput data) throws Exception {
            synchronized (JobProcessManager.this) {
                if (stopped || children.get(jobId) != this) {
                    throw new IOException("Stale job process " + jobId);
                }
            }
            switch (command) {
                case "master":
                    Operation masterOperation = data.readObject();
                    if (!MASTER_OPERATIONS.contains(masterOperation.getClass())) {
                        throw new IOException("Unsupported master operation for job " + jobId);
                    }
                    return NodeEngineUtil.sendOperationToMasterNode(node, masterOperation)
                            .get(55, TimeUnit.SECONDS);
                case "member":
                    Operation op = data.readObject();
                    if (!(op instanceof TracingOperation)
                            || !((TracingOperation) op).targetsJob(jobId)) {
                        throw new IOException("Invalid task destination for job " + jobId);
                    }
                    Address member = data.readObject();
                    // A split request can synchronously assign a split whose reader sends an
                    // event back to the enumerator. Re-entering Hazelcast for each local hop
                    // would pin one generic operation thread per nested call.
                    if (node.getThisAddress().equals(member)) {
                        return channel.request("invoke", op, node.getThisAddress())
                                .get(55, TimeUnit.SECONDS);
                    }
                    return NodeEngineUtil.sendOperationToMemberNode(node, op, member)
                            .get(55, TimeUnit.SECONDS);
                case "status":
                    TaskExecutionState state = data.readObject();
                    TaskGroupLocation group = state.getTaskGroupLocation();
                    Deployment deployed;
                    synchronized (JobProcessManager.this) {
                        deployed = groups.get(group);
                    }
                    if (deployed == null) {
                        throw new IOException("Unknown terminal group " + group);
                    }
                    deployed.result.thenAcceptAsync(
                            result -> {
                                if (result.isSuccess()) {
                                    release(this, group, deployed, state);
                                }
                            },
                            executor);
                    return null;
                case "event":
                    owner.reportEvent(data.readObject());
                    return null;
                case "report":
                    Map<TaskLocation, SeaTunnelMetricsContext> snapshot = data.readObject();
                    if (snapshot.keySet().stream().anyMatch(key -> key.getJobId() != jobId)) {
                        throw new IOException("Invalid metric owner for job " + jobId);
                    }
                    taskNames = data.readObject();
                    metrics = snapshot;
                    return NodeEngineUtil.sendOperationToMasterNode(
                                    node, new ReportMetricsOperation(snapshot))
                            .get(55, TimeUnit.SECONDS);
                case "metrics":
                    return stores.metricsSnapshotStore()
                            .getOrDefault(data.readObject(), new SeaTunnelMetricsContext());
                case "ended":
                    SeaTunnelServer server = node.getService(SeaTunnelServer.SERVICE_NAME);
                    return server.taskIsEnded(data.readObject());
                default:
                    return counter(command, data);
            }
        }

        private Object counter(String command, ObjectDataInput data) throws IOException {
            CounterStateStore<String> store = stores.errorHandlerCounterStore();
            String key = data.readObject();
            switch (command) {
                case "initialize":
                    return store.initializeIfAbsent(key, data.<Long>readObject());
                case "get":
                    return store.get(key);
                case "add":
                    return store.addAndGet(key, data.<Long>readObject());
                case "set":
                    store.set(key, data.<Long>readObject());
                    return null;
                case "remove":
                    store.remove(key);
                    return null;
                default:
                    throw new IOException("Unknown job process request " + command);
            }
        }
    }
}
