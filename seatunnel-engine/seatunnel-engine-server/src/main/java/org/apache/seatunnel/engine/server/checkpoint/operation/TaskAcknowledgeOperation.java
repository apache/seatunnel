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
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.rpc.CheckpointRpc;
import org.apache.seatunnel.engine.server.rpc.RpcOperation;
import org.apache.seatunnel.engine.server.serializable.CheckpointDataSerializerHook;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.List;

@Getter
@AllArgsConstructor
@Slf4j
public class TaskAcknowledgeOperation extends TracingOperation
        implements IdentifiedDataSerializable, RpcOperation {

    private TaskLocation taskLocation;

    private CheckpointBarrier barrier;

    private List<ActionSubtaskState> states;

    public TaskAcknowledgeOperation() {}

    @Override
    public int getFactoryId() {
        return CheckpointDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return CheckpointDataSerializerHook.TASK_ACK_OPERATOR;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeObject(taskLocation);
        out.writeObject(barrier);
        out.writeObject(states);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        taskLocation = in.readObject();
        barrier = in.readObject();
        states = in.readObject();
    }

    @Override
    public RpcMethod rpcMethod() {
        return CheckpointRpc.TASK_ACKNOWLEDGE;
    }

    @Override
    public byte[] encodeRequest() {
        return CheckpointRpc.encodeTaskAcknowledgeRequest(taskLocation, barrier, states);
    }

    @Override
    public Object decodeResponse(byte[] payload) {
        CheckpointRpc.decodeEmptyResponse(payload);
        return null;
    }

    @Override
    public void runInternal() throws Exception {
        log.debug("TaskAcknowledgeOperation {}", taskLocation);
        SeaTunnelServer server = getService();
        decodeResponse(server.getRpcDispatcher().invoke(rpcMethod(), encodeRequest()));
        log.debug("task ack finished {}", taskLocation);
    }
}
