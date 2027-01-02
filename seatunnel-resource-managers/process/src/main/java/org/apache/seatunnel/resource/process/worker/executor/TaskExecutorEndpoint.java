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

import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;

import com.hazelcast.cluster.Address;

/**
 * Operations accepted by a dedicated task executor over its parent connection.
 *
 * <p>READY verifies the job assigned at bootstrap. Deployment, cancellation and cleanup use the
 * execution ID from the physical plan. The executor never registers a separate cluster address.
 */
interface TaskExecutorEndpoint {
    /**
     * Confirms the job ID and starts the local task service once.
     *
     * @param jobId owning job assigned by the worker
     * @return the bound job ID for the parent to validate
     */
    long initialize(long jobId);

    /**
     * Starts an execution attempt or returns its existing deployment result.
     *
     * @param info resolved task group, local jars and execution ID
     * @return the deployment outcome for this attempt
     */
    TaskDeployState deploy(TaskGroupImmutableInformation info);

    /**
     * Runs a forwarded task operation using the original cluster caller.
     *
     * @param operation operation addressed to a task owned by this job
     * @param caller member that initiated the operation
     * @return the original operation response
     * @throws Exception if routing or local execution fails
     */
    Object invoke(TracingOperation operation, Address caller) throws Exception;

    /**
     * Requests cancellation only when the group still runs the specified attempt.
     *
     * @param group location assigned by the master
     * @param executionId attempt to cancel
     * @return a void acknowledgement
     */
    Void cancel(TaskGroupLocation group, long executionId);

    /**
     * Removes a terminal context only if the execution ID still matches.
     *
     * @param group task group whose checkpoint callbacks are complete
     * @param executionId attempt being released
     * @return a void acknowledgement
     */
    Void clean(TaskGroupLocation group, long executionId);

    /**
     * Signals the executor's main thread to stop the local runtime.
     *
     * @return a void acknowledgement, with actual termination observed by the parent watch
     */
    Void stop();
}
