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

package org.apache.seatunnel.benchmark.process;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.resource.process.config.ProcessSpecification;
import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.task.message.TaskMetricsReport;
import org.apache.seatunnel.resource.process.worker.ipc.TaskIpcAdapter;
import org.apache.seatunnel.resource.process.worker.ipc.TaskIpcListener;
import org.apache.seatunnel.resource.process.worker.lifecycle.ProcessLauncher;
import org.apache.seatunnel.resource.process.worker.lifecycle.TaskExecutorProcess;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Reuse the production launcher, worker channel and executor. This listener acknowledges ownership
 * locally and consumes status reports without forwarding them to a master.
 */
public final class ProcessDeploymentFixture implements TaskIpcListener, AutoCloseable {
    private final ProcessWorkerFixture worker = new ProcessWorkerFixture();
    private final ProcessLauncher launcher;
    private final ProcessSpecification spec;
    private final Data task;
    private final Map<Long, CompletableFuture<TaskExecutionState>> pending =
            new ConcurrentHashMap<>();
    private final TaskGroupImmutableInformation[] groups;
    private long executionId;
    private TaskExecutorProcess child;
    private TaskIpcAdapter adapter;

    public ProcessDeploymentFixture(int groupCount) throws Exception {
        groups = new TaskGroupImmutableInformation[groupCount];
        worker.start(groupCount, 1);
        try {
            EngineConfig config = worker.server().getSeaTunnelConfig().getEngineConfig();
            InternalSerializationService serializer =
                    (InternalSerializationService)
                            worker.server().getNodeEngine().getSerializationService();
            launcher =
                    new ProcessLauncher(
                            config,
                            serializer,
                            worker.server().getNodeEngine().getThisAddress().getPort(),
                            Optional.empty());
            int heap = config.getJobProcessHeapMb();
            IpcSettings settings =
                    IpcSettings.resolve(
                            config, Runtime.getRuntime().maxMemory(), 1, (long) heap << 20);
            spec = new ProcessSpecification(1L, heap, groupCount, 15_000L, settings);
            task = serializer.toData(new DoneTask());
        } catch (Exception | Error failure) {
            closeAfterFailure(failure);
            throw failure;
        }
    }

    /** READY validates the job identity before the executor is made available to the caller. */
    public long launch() throws Exception {
        try {
            child = launcher.launch(spec);
            adapter = new TaskIpcAdapter(spec.getJobId(), worker.server(), child, this);
            adapter.start();
            return child.getProcess().pid();
        } catch (Exception | Error failure) {
            closeAfterFailure(failure);
            throw failure;
        }
    }

    /** Reuse physical locations with fresh execution IDs so duplicate DEPLOY cannot pass. */
    public void prepare() {
        for (int i = 0; i < groups.length; i++) {
            long jobId = spec.getJobId();
            groups[i] =
                    new TaskGroupImmutableInformation(
                            jobId,
                            ++executionId,
                            TaskGroupType.DEFAULT,
                            new TaskGroupLocation(jobId, 1, i),
                            "done",
                            List.of(task),
                            List.of(Set.of()),
                            List.of(Set.of()));
            pending.put(executionId, new CompletableFuture<>());
        }
    }

    public int deploy() throws Exception {
        try {
            for (TaskGroupImmutableInformation group : groups) {
                TaskDeployState result = adapter.deploy(group);
                if (!result.isSuccess()) {
                    throw new IllegalStateException(result.getThrowableMsg());
                }
            }
            return groups.length;
        } catch (RuntimeException | Error failure) {
            closeAfterFailure(failure);
            throw failure;
        }
    }

    /** Wait for every terminal status before releasing its exact callback context. */
    public void clean() throws Exception {
        try {
            for (TaskGroupImmutableInformation group : groups) {
                long id = group.getExecutionId();
                TaskExecutionState status = pending.get(id).get(30, TimeUnit.SECONDS);
                pending.remove(id);
                if (status.getExecutionState() != ExecutionState.FINISHED
                        || !group.getTaskGroupLocation().equals(status.getTaskGroupLocation())) {
                    throw new IllegalStateException("Unexpected status for " + id + ": " + status);
                }
                adapter.clean(group.getTaskGroupLocation(), id);
            }
        } catch (Exception | Error failure) {
            closeAfterFailure(failure);
            throw failure;
        }
    }

    @Override
    public void onStatus(long id, TaskExecutionState state) {
        CompletableFuture<TaskExecutionState> completion = pending.get(id);
        if (completion == null || !completion.complete(state)) {
            throw new IllegalStateException("Unexpected status for " + id);
        }
    }

    @Override
    public void onMetrics(TaskMetricsReport report, boolean terminal) {
        // Keep the real IPC acknowledgement, omitting master-side aggregation.
    }

    @Override
    public boolean isCurrent() {
        return true;
    }

    @Override
    public boolean renewOwnership() {
        return true;
    }

    private void closeAfterFailure(Throwable failure) {
        try {
            close();
        } catch (Exception cleanup) {
            failure.addSuppressed(cleanup);
        }
    }

    public void stop() throws Exception {
        if (child != null) {
            try {
                child.release().get(15, TimeUnit.SECONDS);
            } finally {
                if (child.getProcess().isAlive()) {
                    child.getProcess().toHandle().destroyForcibly();
                    child.getChannel().close();
                    child.getProcess().waitFor(5, TimeUnit.SECONDS);
                }
                child = null;
            }
        }
    }

    @Override
    public void close() throws Exception {
        try {
            stop();
        } finally {
            worker.close();
        }
    }

    private static final class DoneTask implements Task {
        private static final long serialVersionUID = 1L;

        @Override
        public Long getTaskID() {
            return 1L;
        }

        @Override
        public void init() {
            // This runs only in the dedicated child. Avoid timing its per-task console output.
            Logger logger = Logger.getLogger(TaskExecutionService.class.getName());
            if (logger.isLoggable(Level.INFO)) {
                logger.setLevel(Level.WARNING);
            }
        }

        @Override
        public ProgressState call() {
            return ProgressState.DONE;
        }
    }
}
