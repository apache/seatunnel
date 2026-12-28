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

import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.rpc.RpcOperation;
import org.apache.seatunnel.engine.server.rpc.TaskRpc;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import com.hazelcast.internal.nio.IOUtil;
import com.hazelcast.internal.serialization.impl.HeapData;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import lombok.NonNull;

import java.io.IOException;

/**
 * Deploys a task group to the worker that owns the slot it was scheduled on.
 *
 * <p>The envelope keeps carrying the group in the Hazelcast-serialized form it always used, while
 * the task group is also kept as a live object on the sending side. That lets the same operation
 * travel as an engine frame on the quorum control plane, where no Hazelcast serialization service
 * exists; the receiving side runs the transport-neutral handler either way.
 */
public class DeployTaskOperation extends TracingOperation
        implements IdentifiedDataSerializable, RpcOperation {

    private byte[] taskImmutableInformation;
    private SlotProfile slotProfile;
    private TaskGroupImmutableInformation group;
    private transient TaskPayloadSerializer serializer;

    private TaskDeployState state;

    public DeployTaskOperation() {}

    /**
     * Creates a deployment from the live task group.
     *
     * <p>The group is not serialized here: the quorum control plane sends the live group in its own
     * frame, and only the Hazelcast envelope needs the bytes, which it produces when the envelope
     * is written. Serializing eagerly would ask the quorum plane's codec to handle the group
     * object, which is a Hazelcast {@code IdentifiedDataSerializable} and not a task payload.
     *
     * @param slotProfile slot the coordinator scheduled the deployment on
     * @param group task group to deploy
     * @param serializer codec of the active control plane, used when the Hazelcast envelope is
     *     written
     */
    public DeployTaskOperation(
            @NonNull SlotProfile slotProfile,
            @NonNull TaskGroupImmutableInformation group,
            @NonNull TaskPayloadSerializer serializer) {
        this.slotProfile = slotProfile;
        this.group = group;
        this.serializer = serializer;
    }

    @Override
    public void runInternal() throws Exception {
        SeaTunnelServer server = getService();
        // The envelope keeps the Hazelcast-serialized group so the wire format does not change;
        // the deployment itself is served by the transport-neutral handler.
        TaskGroupImmutableInformation deployGroup = group;
        if (deployGroup == null) {
            deployGroup =
                    (TaskGroupImmutableInformation)
                            server.getTaskPayloadSerializer().deserialize(taskImmutableInformation);
        }
        state =
                TaskRpc.decodeTaskDeployStateResponse(
                        server.getRpcDispatcher()
                                .invoke(
                                        TaskRpc.DEPLOY_TASK,
                                        TaskRpc.encodeDeployTaskRequest(deployGroup, slotProfile)));
    }

    @Override
    public RpcMethod rpcMethod() {
        return TaskRpc.DEPLOY_TASK;
    }

    @Override
    public byte[] encodeRequest() {
        if (group == null) {
            throw new IllegalStateException(
                    "A deployment decoded from the wire has no live task group and cannot be"
                            + " re-encoded");
        }
        return TaskRpc.encodeDeployTaskRequest(group, slotProfile);
    }

    @Override
    public Object decodeResponse(byte[] payload) {
        return TaskRpc.decodeTaskDeployStateResponse(payload);
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.DEPLOY_TASK_OPERATOR;
    }

    @Override
    public Object getResponse() {
        return state;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        if (taskImmutableInformation == null) {
            if (group == null || serializer == null) {
                throw new IOException(
                        "Cannot encode a task deployment without either the serialized group or "
                                + "the group object and the control plane's codec");
            }
            taskImmutableInformation = serializer.serialize(group);
        }
        IOUtil.writeData(out, new HeapData(taskImmutableInformation));
        out.writeObject(slotProfile);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        taskImmutableInformation = IOUtil.readData(in).toByteArray();
        slotProfile = in.readObject();
    }
}
