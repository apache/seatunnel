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
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.cluster.hazelcast.MemberRpcCapabilities;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.rpc.MemberRpcCaller;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.operation.AsyncOperation;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.nio.BufferObjectDataInput;
import com.hazelcast.internal.util.executor.ExecutorType;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.ExceptionAction;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/** Delivers an opaque SeaTunnel RPC frame to the member incarnation observed before sending. */
public final class HazelcastMemberRpcOperation extends AsyncOperation {
    /** First member-frame carrier in the service operation factory, following the 3.1.0 IDs. */
    public static final int TYPE = 18;

    private static final String EXECUTOR_NAME = "seatunnel-member-rpc";

    /** Registers the member's frame dispatcher with Hazelcast's node-owned cached worker pool. */
    public static void registerExecutor(NodeEngine engine) {
        // A handler may synchronously call another handler on this member, including itself.
        // A fixed-size queueing executor can exhaust its workers waiting for those nested calls.
        engine.getExecutionService()
                .register(EXECUTOR_NAME, Integer.MAX_VALUE, Integer.MAX_VALUE, ExecutorType.CACHED);
    }

    private UUID recipient;
    private byte[] frame;
    private MDCContext context;

    /** Constructor used by the Hazelcast factory. */
    public HazelcastMemberRpcOperation() {}

    /** Captures the target UUID and tracing context for one invocation. */
    public HazelcastMemberRpcOperation(UUID recipient, byte[] frame) {
        if (frame.length > MemberRpcTransport.MAX_FRAME_BYTES) {
            throw new IllegalArgumentException("Member RPC frame exceeds the transport limit");
        }
        this.recipient = recipient;
        this.frame = frame;
        this.context = MDCContext.current();
    }

    @Override
    protected PassiveCompletableFuture<byte[]> doRun() {
        Address caller = getCallerAddress();
        UUID callerId = getCallerUuid();
        validateMembers(caller, callerId);
        EngineMember member = getService();
        return new PassiveCompletableFuture<>(
                CompletableFuture.supplyAsync(
                                () -> dispatch(member, caller, callerId),
                                getNodeEngine().getExecutionService().getExecutor(EXECUTOR_NAME))
                        .thenCompose(Function.identity())
                        .thenApply(
                                reply -> {
                                    if (reply.length > MemberRpcTransport.MAX_FRAME_BYTES) {
                                        throw new IllegalArgumentException(
                                                "Member RPC reply exceeds the transport limit");
                                    }
                                    return reply;
                                }));
    }

    private CompletionStage<byte[]> dispatch(EngineMember member, Address caller, UUID callerId) {
        try (MDCContext ignored = context.activate()) {
            // Recheck the incarnation after the handoff. The address can be reused by a new member.
            validateMembers(caller, callerId);
            return MemberRpcCaller.fromMember(
                    HazelcastMemberEndpoints.toEndpoint(caller), member::handleMemberRpc, frame);
        } catch (Exception failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private void validateMembers(Address caller, UUID callerId) {
        if (!recipient.equals(getNodeEngine().getLocalMember().getUuid())
                || !MemberRpcCapabilities.supportsMemberFrames(getNodeEngine().getLocalMember())) {
            throw new IllegalStateException("Member RPC recipient changed before delivery");
        }
        if (caller == null
                || callerId == null
                || getNodeEngine().getClusterService().getMember(caller, callerId) == null) {
            throw new IllegalStateException("Member RPC caller is no longer a member");
        }
    }

    @Override
    public ExceptionAction onInvocationException(Throwable failure) {
        return ExceptionAction.THROW_EXCEPTION;
    }

    @Override
    public int getClassId() {
        return TYPE;
    }

    @Override
    public String getServiceName() {
        return EngineMember.SERVICE_NAME;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeLong(recipient.getMostSignificantBits());
        out.writeLong(recipient.getLeastSignificantBits());
        out.writeString(context.toString());
        out.writeInt(frame.length);
        out.write(frame);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        recipient = new UUID(in.readLong(), in.readLong());
        context = MDCContext.valueOf(in.readString());
        int length = in.readInt();
        if (length < 0 || length > MemberRpcTransport.MAX_FRAME_BYTES) {
            throw new IOException("Invalid member RPC frame length: " + length);
        }
        if (in instanceof BufferObjectDataInput) {
            // Member network reads have a complete buffer. Validate its extent before allocation.
            BufferObjectDataInput buffer = (BufferObjectDataInput) in;
            long last = (long) buffer.position() + length - 1;
            if (length > 0 && (last > Integer.MAX_VALUE || buffer.read((int) last) < 0)) {
                throw new EOFException("Truncated member RPC frame");
            }
            frame = new byte[length];
            in.readFully(frame);
        } else {
            byte[] chunk = new byte[Math.min(length, 8192)];
            ByteArrayOutputStream bytes = new ByteArrayOutputStream(chunk.length);
            for (int remaining = length; remaining > 0; ) {
                int count = Math.min(chunk.length, remaining);
                in.readFully(chunk, 0, count);
                bytes.write(chunk, 0, count);
                remaining -= count;
            }
            frame = bytes.toByteArray();
        }
    }
}
