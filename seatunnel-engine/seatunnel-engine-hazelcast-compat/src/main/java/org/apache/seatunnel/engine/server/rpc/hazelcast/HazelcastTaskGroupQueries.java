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

package org.apache.seatunnel.engine.server.rpc.hazelcast;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.cluster.hazelcast.MemberRpcCapabilities;
import org.apache.seatunnel.engine.hazelcast.compat.TaskGroupMemberOperation;
import org.apache.seatunnel.engine.protocol.TaskGroupProtocol;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupIsExecutingOperation;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupAddressOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;
import lombok.extern.slf4j.Slf4j;

import java.net.InetSocketAddress;
import java.net.ProtocolException;
import java.util.concurrent.ExecutionException;
import java.util.function.Supplier;

/**
 * Selects the task-group wire format for the current destination member on each read-only query.
 */
@Slf4j
public final class HazelcastTaskGroupQueries {
    private HazelcastTaskGroupQueries() {}

    /**
     * Asks a worker whether the group still runs during pipeline recovery.
     *
     * @param engine local member
     * @param worker current worker address recorded by the coordinator
     * @param group group to check
     * @return true when the group has an active context
     * @throws InterruptedException when the caller is interrupted
     * @throws ExecutionException when the remote lookup or reply validation fails
     */
    public static boolean isExecuting(NodeEngine engine, Address worker, TaskGroupLocation group)
            throws ExecutionException, InterruptedException {
        return invoke(
                engine,
                worker,
                group,
                TaskGroupProtocol.Query.IS_EXECUTING,
                () -> new CheckTaskGroupIsExecutingOperation(group),
                TaskGroupProtocol::readExecutionReply);
    }

    /**
     * Asks the current coordinator for the worker owning a task's group.
     *
     * @param engine local member
     * @param task enumerator or committer location
     * @return address returned by the coordinator, or null if its slot has no worker
     * @throws InterruptedException when the caller is interrupted
     * @throws ExecutionException when the remote lookup or reply validation fails
     */
    public static Address address(NodeEngine engine, TaskLocation task)
            throws ExecutionException, InterruptedException {
        return address(engine, NodeEngineUtil.requireCoordinator(engine), task);
    }

    static Address address(NodeEngine engine, Address coordinator, TaskLocation task)
            throws ExecutionException, InterruptedException {
        return invoke(
                engine,
                coordinator,
                task.getTaskGroupLocation(),
                TaskGroupProtocol.Query.GET_ADDRESS,
                () -> new GetTaskGroupAddressOperation(task),
                bytes -> {
                    InetSocketAddress endpoint = TaskGroupProtocol.readAddressReply(bytes);
                    return endpoint == null
                            ? null
                            : HazelcastMemberEndpoints.toAddress(
                                    new MemberEndpoint(
                                            endpoint.getHostString(), endpoint.getPort()));
                });
    }

    private static <T> T invoke(
            NodeEngine engine,
            Address target,
            TaskGroupLocation group,
            TaskGroupProtocol.Query query,
            Supplier<Operation> legacy,
            ReplyDecoder<T> decoder)
            throws InterruptedException, ExecutionException {
        Member member = engine.getClusterService().getMember(target);
        if (MemberRpcCapabilities.supportsTaskGroupV1(member)) {
            log.debug("Sending {} to {} using task-group RPC v1", query, target);
            byte[] frame =
                    TaskGroupProtocol.request(
                            query, group.getJobId(), group.getPipelineId(), group.getTaskGroupId());
            try {
                byte[] reply =
                        NodeEngineUtil.<byte[]>sendOperationToMemberNode(
                                        engine, new TaskGroupMemberOperation(frame), target)
                                .get();
                return decoder.decode(reply);
            } catch (ProtocolException e) {
                throw new ExecutionException(e);
            } catch (ExecutionException e) {
                // A rolling downgrade may reuse the address between capability selection and send.
                // Retry this read only when membership confirms a different, legacy incarnation.
                Member current = engine.getClusterService().getMember(target);
                if (current == null
                        || member.getUuid().equals(current.getUuid())
                        || MemberRpcCapabilities.supportsTaskGroupV1(current)) {
                    throw e;
                }
            }
        }
        log.debug("Sending {} to {} using the 3.1.0 member operation", query, target);
        return NodeEngineUtil.<T>sendOperationToMemberNode(engine, legacy.get(), target).get();
    }

    /** Decodes the reply payload of a task-group query using that query's response format. */
    private interface ReplyDecoder<T> {
        /** Reads one reply payload and returns the query result. */
        T decode(byte[] reply) throws ProtocolException;
    }
}
