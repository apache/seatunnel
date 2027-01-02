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

package org.apache.seatunnel.resource.process.worker.ipc;

import org.apache.seatunnel.engine.server.execution.gateway.MemberTaskOperationGateway;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.resource.process.ipc.JobProcessChannel;
import org.apache.seatunnel.resource.process.task.TaskOperationRouting;
import org.apache.seatunnel.resource.process.task.message.OperationCall;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

/** Routes cluster calls after verifying the operation belongs to this job. */
final class WorkerOperationHandler {
    private final long jobId;
    private final Address localAddress;
    private final MemberTaskOperationGateway gateway;
    private final JobProcessChannel channel;

    WorkerOperationHandler(long jobId, NodeEngineImpl node, JobProcessChannel channel) {
        this.jobId = jobId;
        this.localAddress = node.getThisAddress();
        this.gateway = new MemberTaskOperationGateway(node);
        this.channel = channel;
    }

    /**
     * Validates the operation's concrete type and job before invoking the master through the parent
     * node.
     */
    Object sendToMaster(TracingOperation masterOperation) throws Exception {
        if (!TaskOperationRouting.permitsMasterOperation(masterOperation, jobId)) {
            throw new IOException("Unsupported master operation for job " + jobId);
        }
        return gateway.sendToMaster(masterOperation)
                .get(channel.settings().nestedTimeoutMs(), TimeUnit.MILLISECONDS);
    }

    /**
     * Routes a verified operation to the destination member. Local nested calls return through the
     * same channel to avoid occupying another cluster operation thread.
     */
    Object sendToMember(OperationCall call) throws Exception {
        TracingOperation operation = call.getOperation();
        if (!TaskOperationRouting.targetsJob(operation, jobId)) {
            throw new IOException("Invalid task destination for job " + jobId);
        }
        Address member = call.getAddress();
        // A split request can synchronously assign a split whose reader sends an
        // event back to the enumerator. Re-entering Hazelcast for each local hop
        // would pin one generic operation thread per nested call.
        if (localAddress.equals(member)) {
            return channel.request(TaskOperationRouting.workerCommand(operation), call)
                    .get(channel.settings().nestedTimeoutMs(), TimeUnit.MILLISECONDS);
        }
        return gateway.sendToMember(operation, member)
                .get(channel.settings().nestedTimeoutMs(), TimeUnit.MILLISECONDS);
    }
}
