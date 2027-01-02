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

package org.apache.seatunnel.engine.server.task.operation;

import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

/**
 * An incoming operation addressed to one task on a worker.
 *
 * <p>The address used to send the operation selects a worker. The recipient in the payload selects
 * a task on that worker. For example, a reader requesting a split supplies its own location as well
 * as the enumerator's. The enumerator handles the request.
 *
 * <p>Subclasses expose the recipient from their existing payload and implement {@link
 * #runInternal()} for local handling. This base class adds no serialized fields. Operations that
 * mention a task only to report its status to the master should extend {@link TracingOperation}
 * directly.
 */
public abstract class WorkerTaskOperation extends TracingOperation
        implements IdentifiedDataSerializable {

    /**
     * Returns the task that handles this operation. Its location is a routing key and can be reused
     * after recovery. It cannot by itself establish ownership of a particular deployment.
     *
     * @return the recipient encoded in this operation's payload
     */
    public abstract TaskLocation getTargetTaskLocation();

    /**
     * Looks up the active deployment once. Use this for a request that must fail if its recipient
     * is missing, or when the operation owns the retry policy. For example, a writer may need to
     * retry registration even after the committer has been published.
     *
     * <p>Use the returned context for the task, its classloader and any asynchronous submission. A
     * second lookup by location could select a replacement deployment.
     *
     * @return the active context for the target task
     * @throws TaskGroupContextNotFoundException if the group is missing or has finished
     */
    protected final TaskGroupContext getActiveGroup() {
        TaskOperationService service = getService();
        return service.getTaskExecutionService()
                .getActiveExecutionContext(getTargetTaskLocation().getTaskGroupLocation());
    }

    /**
     * Looks up the recipient of a checkpoint completion, abort or end notification once. The worker
     * retains a finished group so it can still receive these callbacks. Once cleanup has removed
     * that context, waiting for another deployment could deliver the old notification to a
     * different task at the same location.
     *
     * @return the active context, or the retained context if the group has finished
     * @throws TaskGroupContextNotFoundException if neither context is available
     */
    protected final TaskGroupContext getCheckpointGroup() {
        TaskOperationService service = getService();
        return service.getTaskExecutionService()
                .getExecutionContext(getTargetTaskLocation().getTaskGroupLocation());
    }

    /**
     * Waits for an active deployment when the request can arrive before its recipient. Only a
     * missing group is retried, within the operation retry budget and while the cluster has not
     * recorded a terminal state.
     *
     * <p>Use this only when a later deployment at the same location may receive the request.
     * Callback execution and asynchronous submission stay outside the retry loop, even if they fail
     * with {@link TaskGroupContextNotFoundException}.
     *
     * @return the first active context found for the target task
     * @throws Exception if the lookup fails, the retry budget is exhausted or the wait is
     *     interrupted
     */
    protected final TaskGroupContext awaitActiveGroup() throws Exception {
        TaskOperationService service = getService();
        TaskGroupLocation group = getTargetTaskLocation().getTaskGroupLocation();
        return RetryUtils.retryWithException(
                this::getActiveGroup,
                new RetryUtils.RetryMaterial(
                        Constant.OPERATION_RETRY_TIME,
                        true,
                        failure ->
                                failure instanceof TaskGroupContextNotFoundException
                                        && !service.taskIsEnded(group),
                        Constant.OPERATION_RETRY_SLEEP));
    }

    /**
     * Routes the original invocation through the bound {@link TaskOperationService} while the trace
     * installed by {@link #run()} is active.
     */
    @Override
    protected final void dispatch() throws Exception {
        TaskOperationService service = getService();
        service.getTaskExecutionService().executeOperation(this);
    }

    @Override
    public String getServiceName() {
        return SeaTunnelServer.SERVICE_NAME;
    }
}
