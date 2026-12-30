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

import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.common.exception.JobRestoreInProgressException;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.task.operation.NotifyTaskStatusOperation;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.HazelcastOverloadException;
import com.hazelcast.logging.ILogger;
import com.hazelcast.spi.exception.RetryableHazelcastException;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** Sends the same execution outcome to the current Master until it is acknowledged or retired. */
public final class WorkerTerminalReporter {
    private final NodeEngineImpl nodeEngine;
    private final ILogger logger;
    private final BooleanSupplier running;

    WorkerTerminalReporter(NodeEngineImpl nodeEngine, BooleanSupplier running) {
        this.nodeEngine = nodeEngine;
        this.logger = nodeEngine.getLoggingService().getLogger(WorkerTerminalReporter.class);
        this.running = running;
    }

    /** Called after local teardown. Keep pending ownership visible throughout retries. */
    public void report(TaskGroupLocation taskGroupLocation, TaskExecutionState taskExecutionState) {
        while (running.getAsBoolean()) {
            try {
                sendTaskStatus(taskGroupLocation, taskExecutionState);
                return;
            } catch (JobNotFoundException gone) {
                logger.warning(
                        "Cannot report task status for a retired job " + taskGroupLocation, gone);
                return;
            } catch (JobRestoreInProgressException
                    | HazelcastOverloadException
                    | RetryableHazelcastException
                    | CancellationException
                    | InterruptedException
                    | ExecutionException failure) {
                // Hazelcast may reject invoke() synchronously before allocating a call ID.
                // Keep the execution visible to takeover until the original report is resolved.
                if (failure.getCause() instanceof JobNotFoundException) {
                    logger.warning(
                            "Cannot report task status for a retired job " + taskGroupLocation,
                            failure);
                    return;
                }
                logger.warning(
                        "Retrying task status for "
                                + taskGroupLocation
                                + " execution "
                                + taskExecutionState.getExecutionId(),
                        failure);
                if (!running.getAsBoolean()) {
                    return;
                }
                try {
                    TimeUnit.SECONDS.sleep(1);
                } catch (InterruptedException interrupted) {
                    logger.fine("Interrupted during task status backoff for " + taskGroupLocation);
                }
            }
        }
    }

    /** Resolve the current master for each attempt, including after synchronous rejection. */
    void sendTaskStatus(TaskGroupLocation location, TaskExecutionState state)
            throws ExecutionException, InterruptedException {
        Address master = nodeEngine.getMasterAddress();
        if (master == null) {
            throw new JobRestoreInProgressException("Awaiting master election for " + location);
        }
        nodeEngine
                .getOperationService()
                .createInvocationBuilder(
                        SeaTunnelServer.SERVICE_NAME,
                        new NotifyTaskStatusOperation(location, state),
                        master)
                .invoke()
                .get();
    }
}
