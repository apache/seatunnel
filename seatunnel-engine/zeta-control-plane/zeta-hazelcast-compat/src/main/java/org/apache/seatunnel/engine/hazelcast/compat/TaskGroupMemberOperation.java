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

package org.apache.seatunnel.engine.hazelcast.compat;

import org.apache.seatunnel.api.tracing.MDCContext;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.serializeable.SeaTunnelFactoryIdConstant;
import org.apache.seatunnel.engine.protocol.TaskGroupProtocol;

import com.hazelcast.internal.serialization.impl.FactoryIdHelper;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.io.IOException;

/**
 * Member-connection carrier for a bounded task-group request. Only peers which explicitly
 * advertised the version-one capability can receive this operation. Member authentication, failover
 * detection, invocation timeouts and reply correlation remain the responsibility of the existing
 * connection.
 */
public final class TaskGroupMemberOperation extends Operation
        implements IdentifiedDataSerializable {
    /** Additive type in the SeaTunnel task serializer factory; all 3.1.0 IDs stay reserved. */
    public static final int TYPE = 30;

    private byte[] request;
    private byte[] reply;
    private MDCContext context;

    /** Creates an empty carrier for the member serializer. */
    public TaskGroupMemberOperation() {}

    /**
     * Creates one request to an already-negotiated member. Its tracing context follows the caller.
     *
     * @param request one complete version-one task-group query
     */
    public TaskGroupMemberOperation(byte[] request) {
        if (request.length != TaskGroupProtocol.REQUEST_SIZE) {
            throw new IllegalArgumentException("Invalid task-group frame size");
        }
        this.request = request;
        this.context = MDCContext.current();
    }

    /** Local binding installed by a SeaTunnel member that advertises this operation. */
    public interface Handler {
        /**
         * Executes a read-only request on the receiving member after authentication.
         *
         * @param request complete task-group frame
         * @return complete reply frame
         * @throws Exception if request validation, lookup, or reply encoding fails
         */
        byte[] handleTaskGroupQuery(byte[] request) throws Exception;
    }

    @Override
    public void run() throws Exception {
        Handler handler = (Handler) ((NodeEngineImpl) getNodeEngine()).getNode().getNodeExtension();
        try (MDCContext ignored = context.activate()) {
            reply = handler.handleTaskGroupQuery(request);
        }
    }

    @Override
    public Object getResponse() {
        return reply;
    }

    @Override
    public String getServiceName() {
        return Constant.SEATUNNEL_SERVICE_NAME;
    }

    @Override
    public int getFactoryId() {
        return FactoryIdHelper.getFactoryId(
                SeaTunnelFactoryIdConstant.SEATUNNEL_TASK_DATA_SERIALIZER_FACTORY,
                SeaTunnelFactoryIdConstant.SEATUNNEL_TASK_DATA_SERIALIZER_FACTORY_ID);
    }

    @Override
    public int getClassId() {
        return TYPE;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeString(context.toString());
        out.write(request);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        context = MDCContext.valueOf(in.readString());
        request = new byte[TaskGroupProtocol.REQUEST_SIZE];
        in.readFully(request);
    }
}
