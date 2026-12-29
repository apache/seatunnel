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

package org.apache.seatunnel.resource.process.worker.executor;

import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.resource.process.ipc.JobProcessChannel;
import org.apache.seatunnel.resource.process.lease.JobProcessLease;
import org.apache.seatunnel.resource.process.task.TaskOperationRouting;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.spi.impl.operationservice.OperationAccessor;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;

/**
 * Runs the task runtime for one job inside a dedicated JVM.
 *
 * <p>The executor supplies the service expected by existing task operations. Its parent owns member
 * registration, slot assignment and cluster communication. Only the READY handshake starts the
 * local task service.
 */
@Slf4j
final class TaskExecutor extends SeaTunnelServer implements TaskExecutorEndpoint {
    private final JobProcessLease lease;
    private final ExecutorTaskService tasks;
    private volatile long jobId;
    private final TaskIpcClient client;

    TaskExecutor(
            SeaTunnelConfig config,
            InternalSerializationService serializer,
            JobProcessChannel channel,
            JobProcessLease lease) {
        // Do not call SeaTunnelServer.init(): the parent owns membership and slot registration.
        super(config);
        this.client = new TaskIpcClient(channel);
        this.lease = lease;
        this.tasks = new ExecutorTaskService(config, serializer, client, lease);
    }

    private final CountDownLatch stopped = new CountDownLatch(1);
    private volatile ExecutionState state = ExecutionState.CREATED;

    /**
     * Starts the command pipeline and renews the parent lease until shutdown. Loss of the parent
     * terminates the child so an isolated job cannot continue after its worker has disappeared.
     */
    void run(long owner) throws InterruptedException {
        jobId = owner;
        lease.start(client::renewLease);
        client.start(this);
        try {
            stopped.await();
        } finally {
            tasks.shutdown();
            state = ExecutionState.FINISHED;
        }
    }

    /**
     * Binds the job exactly once. A failed startup never makes this executor available for task
     * deployment.
     */
    @Override
    public synchronized long initialize(long owner) {
        if (state != ExecutionState.CREATED || owner != jobId) {
            throw new IllegalStateException("Cannot initialize executor in " + state);
        }
        state = ExecutionState.INITIALIZING;
        tasks.start();
        state = ExecutionState.RUNNING;
        return owner;
    }

    /**
     * Signals the main thread so the IPC handler can return without waiting for service shutdown.
     */
    @Override
    public synchronized Void stop() {
        state = ExecutionState.CANCELING;
        stopped.countDown();
        return null;
    }

    /** Rejects commands received before READY, after shutdown or for another job. */
    private void checkRunning(long owner) {
        if (owner != jobId || state != ExecutionState.RUNNING) {
            throw new IllegalStateException(
                    "Cannot execute job " + owner + " in " + state + " for job " + jobId);
        }
    }

    @Override
    public TaskDeployState deploy(TaskGroupImmutableInformation info) {
        checkRunning(info.getJobId());
        checkRunning(info.getTaskGroupLocation().getJobId());
        return tasks.deploy(info);
    }

    @Override
    public Void cancel(TaskGroupLocation group, long executionId) {
        checkRunning(group.getJobId());
        tasks.cancelExecution(group, executionId);
        return null;
    }

    @Override
    public Void clean(TaskGroupLocation group, long executionId) {
        checkRunning(group.getJobId());
        tasks.cleanExecution(group, executionId);
        return null;
    }

    /**
     * Checks the operation recipient, restores the original caller and executes against this local
     * service. The operation's existing response becomes the IPC reply.
     */
    @Override
    public Object invoke(TracingOperation operation, Address caller) throws Exception {
        TaskLocation target = TaskOperationRouting.workerTarget(operation);
        if (target == null) {
            throw new IOException("Unexpected operation for job " + jobId);
        }
        checkRunning(target.getJobId());
        operation.setService(this);
        OperationAccessor.setCallerAddress(operation, caller);
        operation.run();
        return operation.getResponse();
    }

    @Override
    public TaskExecutionService getTaskExecutionService() {
        return tasks;
    }

    @Override
    public boolean taskIsEnded(TaskGroupLocation location) {
        return client.taskIsEnded(location);
    }
}
