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
import org.apache.seatunnel.engine.protocol.TaskCommandProtocol;

import com.hazelcast.internal.serialization.impl.FactoryIdHelper;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.ExceptionAction;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.io.IOException;
import java.util.UUID;

/** Executes one bounded engine command on the negotiated member incarnation. */
public final class TaskCommandMemberOperation extends Operation
        implements IdentifiedDataSerializable {
    /** New serializer type in the existing SeaTunnel task factory. */
    public static final int TYPE = 31;

    private UUID recipient;
    private byte[] request;
    private MDCContext context;

    /** Constructor used by the transport serializer. */
    public TaskCommandMemberOperation() {}

    /** Captures a single send to the member which advertised version one. */
    public TaskCommandMemberOperation(UUID recipient, byte[] request) {
        if (request.length != TaskCommandProtocol.FRAME_SIZE) {
            throw new IllegalArgumentException("Invalid task command frame size");
        }
        this.recipient = recipient;
        this.request = request;
        this.context = MDCContext.current();
    }

    /** Implemented by the member extension that advertises this command protocol. */
    public interface Handler {
        /** Validates and executes the command, propagating failures to its caller. */
        void handleTaskCommand(byte[] request) throws Exception;
    }

    @Override
    public void run() throws Exception {
        NodeEngineImpl engine = (NodeEngineImpl) getNodeEngine();
        if (!recipient.equals(engine.getLocalMember().getUuid())) {
            throw new IllegalStateException("Target member changed before task command delivery");
        }
        Handler handler = (Handler) engine.getNode().getNodeExtension();
        try (MDCContext ignored = context.activate()) {
            handler.handleTaskCommand(request);
        }
    }

    @Override
    public ExceptionAction onInvocationException(Throwable failure) {
        return ExceptionAction.THROW_EXCEPTION;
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
    public String getServiceName() {
        return Constant.SEATUNNEL_SERVICE_NAME;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeLong(recipient.getMostSignificantBits());
        out.writeLong(recipient.getLeastSignificantBits());
        out.writeString(context.toString());
        out.write(request);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        recipient = new UUID(in.readLong(), in.readLong());
        context = MDCContext.valueOf(in.readString());
        request = new byte[TaskCommandProtocol.FRAME_SIZE];
        in.readFully(request);
    }
}
