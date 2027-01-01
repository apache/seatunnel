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
import org.apache.seatunnel.engine.server.TaskExecutionService;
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
     * Resolve the recipient before invoking user code. Only a missing group can retry. Once
     * resolved, take the task, its loader and any async registration from this same deployment.
     */
    protected final TaskGroupContext resolveActiveGroup() throws Exception {
        return resolveGroup(false);
    }

    /** Completion and end callbacks may still need a finished group's retained state. */
    protected final TaskGroupContext resolveCheckpointGroup() throws Exception {
        return resolveGroup(true);
    }

    private TaskGroupContext resolveGroup(boolean allowFinished) throws Exception {
        TaskOperationService service = getService();
        TaskExecutionService tasks = service.getTaskExecutionService();
        TaskGroupLocation group = getTargetTaskLocation().getTaskGroupLocation();
        return RetryUtils.retryWithException(
                () ->
                        allowFinished
                                ? tasks.getExecutionContext(group)
                                : tasks.getActiveExecutionContext(group),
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
