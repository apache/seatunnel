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

import org.apache.seatunnel.engine.cluster.hazelcast.MemberRpcCapabilities;
import org.apache.seatunnel.engine.hazelcast.compat.TaskCommandMemberOperation;
import org.apache.seatunnel.engine.protocol.TaskCommandProtocol;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import lombok.extern.slf4j.Slf4j;

import java.util.function.Supplier;

/** Selects the wire once per mutation, using the target's membership advertisement before send. */
@Slf4j
public final class HazelcastTaskCommands {
    private HazelcastTaskCommands() {}

    /**
     * Returns the original invocation future from the selected carrier. Delivery to a new member is
     * restricted to its observed UUID. A lost response never causes a cross-protocol resend.
     *
     * @param legacyOnly use the released invocation for callers linked against the 3.1 Java ABI
     * @param argument zero for start, checkpoint ID for worker checkpoint callbacks, job ID for
     *     source close
     */
    public static InvocationFuture<Object> send(
            NodeEngine node,
            Address target,
            boolean legacyOnly,
            TaskCommandProtocol.Command command,
            TaskLocation task,
            long argument,
            Supplier<Operation> legacy) {
        Member member = legacyOnly ? null : node.getClusterService().getMember(target);
        if (!MemberRpcCapabilities.supportsTaskCommandV1(member)) {
            log.debug("Sending {} to {} using the 3.1.0 member operation", command, target);
            return NodeEngineUtil.sendOperationToMemberNode(node, legacy.get(), target);
        }
        log.debug("Sending {} to {} using task-command RPC v1", command, target);
        byte[] frame =
                TaskCommandProtocol.encode(
                        command,
                        task.getJobId(),
                        task.getPipelineId(),
                        task.getTaskGroupLocation().getTaskGroupId(),
                        task.getTaskID(),
                        task.getTaskIndex(),
                        argument);
        return node.getOperationService()
                .createInvocationBuilder(
                        EngineMember.SERVICE_NAME,
                        new TaskCommandMemberOperation(member.getUuid(), frame),
                        target)
                .setTryCount(1)
                .setAsync()
                .invoke();
    }
}
