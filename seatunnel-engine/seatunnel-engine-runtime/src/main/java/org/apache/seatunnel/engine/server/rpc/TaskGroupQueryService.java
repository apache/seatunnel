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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.protocol.TaskGroupProtocol;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import java.net.InetSocketAddress;
import java.util.Objects;

/** The task-placement queries used by both 3.1.0 operations and versioned engine messages. */
public final class TaskGroupQueryService {
    private TaskGroupQueryService() {}

    /**
     * Dispatches a validated task-group query to the local service.
     *
     * @param server receiving member
     * @param bytes one complete engine request
     * @return one complete engine reply
     * @throws Exception if decoding, querying or encoding the response fails
     */
    public static byte[] respond(EngineMember server, byte[] bytes) throws Exception {
        TaskGroupProtocol.Request request = TaskGroupProtocol.readRequest(bytes);
        TaskGroupLocation location =
                new TaskGroupLocation(request.jobId, request.pipelineId, request.groupId);
        switch (request.query) {
            case IS_EXECUTING:
                return TaskGroupProtocol.executionReply(isExecuting(server, location));
            case GET_ADDRESS:
                MemberEndpoint address = address(server, location);
                return TaskGroupProtocol.addressReply(
                        address == null
                                ? null
                                : InetSocketAddress.createUnresolved(
                                        address.getHost(), address.getPort()));
            default:
                throw new IllegalArgumentException("Unknown task-group query " + request.query);
        }
    }

    /**
     * Looks for a group's active execution context on a worker.
     *
     * @param server receiving worker
     * @param location group identity
     * @return false when the context is absent or has already been cleaned up
     */
    public static boolean isExecuting(EngineMember server, TaskGroupLocation location) {
        try {
            return server.getTaskExecutionService().getActiveExecutionContext(location) != null;
        } catch (TaskGroupContextNotFoundException e) {
            return false;
        }
    }

    /** Reads the last recorded execution state without waiting for a running job master. */
    public static boolean isEnded(EngineMember member, TaskGroupLocation group) {
        Object state = member.getEngineContext().getStateStores().jobStateStore().get(group);
        return state != null && ((ExecutionState) state).isEndState();
    }

    /**
     * Resolves the worker assigned to a group, preserving the coordinator's lookup retry policy.
     *
     * @param server coordinator which owns the job
     * @param location group identity
     * @return address of the assigned slot, or null if that slot has no worker
     * @throws Exception if the coordinator cannot complete the lookup
     */
    public static MemberEndpoint address(EngineMember server, TaskGroupLocation location)
            throws Exception {
        return RetryUtils.retryWithException(
                () ->
                        server.getCoordinatorService()
                                .getJobMaster(location.getJobId())
                                .queryTaskGroupEndpoint(location),
                new RetryUtils.RetryMaterial(
                        EngineConfig.OPERATION_RETRY_TIME,
                        true,
                        Objects::nonNull,
                        EngineConfig.OPERATION_RETRY_SLEEP));
    }
}
