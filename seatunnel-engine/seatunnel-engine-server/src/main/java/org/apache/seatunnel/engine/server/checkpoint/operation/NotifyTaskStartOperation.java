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

package org.apache.seatunnel.engine.server.checkpoint.operation;

import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.rpc.RpcOperation;
import org.apache.seatunnel.engine.server.rpc.TaskRpc;
import org.apache.seatunnel.engine.server.serializable.CheckpointDataSerializerHook;
import org.apache.seatunnel.engine.server.task.operation.TaskOperation;

import lombok.NoArgsConstructor;

@NoArgsConstructor
public class NotifyTaskStartOperation extends TaskOperation implements RpcOperation {

    public NotifyTaskStartOperation(TaskLocation taskLocation) {
        super(taskLocation);
    }

    @Override
    public int getFactoryId() {
        return CheckpointDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return CheckpointDataSerializerHook.NOTIFY_TASK_START_OPERATOR;
    }

    @Override
    public void runInternal() throws Exception {
        SeaTunnelServer server = getService();
        TaskRpc.decodeEmptyResponse(
                server.getRpcDispatcher()
                        .invoke(
                                TaskRpc.NOTIFY_TASK_START,
                                TaskRpc.encodeTaskLocationRequest(taskLocation)));
    }

    @Override
    public RpcMethod rpcMethod() {
        return TaskRpc.NOTIFY_TASK_START;
    }

    @Override
    public byte[] encodeRequest() {
        return TaskRpc.encodeTaskLocationRequest(taskLocation);
    }

    @Override
    public Object decodeResponse(byte[] payload) {
        TaskRpc.decodeEmptyResponse(payload);
        return null;
    }
}
