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
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.hazelcast.compat.HazelcastMemberRpcOperation;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;
import org.apache.seatunnel.engine.server.EngineMember;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.spi.impl.NodeEngine;

import java.util.concurrent.TimeUnit;

/** Sends engine frames through the local Hazelcast member without opening another listener. */
public final class HazelcastMemberRpcTransport implements MemberRpcTransport {
    private final NodeEngine node;
    private final long timeoutMillis;
    private volatile boolean closed;

    /**
     * Attaches to a running member. The member retains ownership of its operation service.
     *
     * @param node local Hazelcast member
     * @param timeoutMillis deadline for receiving an operation response
     */
    public HazelcastMemberRpcTransport(NodeEngine node, long timeoutMillis) {
        this.node = node;
        this.timeoutMillis = timeoutMillis;
    }

    /** Returns the capability of a live member. A missing member cannot select a legacy route. */
    public boolean supportsMemberFrames(MemberEndpoint target) {
        return MemberRpcCapabilities.supportsMemberFrames(
                requireMember(HazelcastMemberEndpoints.toAddress(target)));
    }

    private Member requireMember(Address address) {
        Member member = node.getClusterService().getMember(address);
        if (member == null) {
            throw new IllegalStateException("RPC target is no longer a member: " + address);
        }
        return member;
    }

    @Override
    public CompletableFuture<byte[]> request(MemberEndpoint target, byte[] frame) {
        try {
            if (closed) {
                throw new IllegalStateException("Member RPC transport is closed");
            }
            Address address = HazelcastMemberEndpoints.toAddress(target);
            Member member = requireMember(address);
            if (!MemberRpcCapabilities.supportsMemberFrames(member)) {
                throw new IllegalStateException(
                        "Member does not accept engine RPC frames: " + address);
            }
            CompletableFuture<byte[]> response = new CompletableFuture<>();
            node.getOperationService()
                    .createInvocationBuilder(
                            EngineMember.SERVICE_NAME,
                            new HazelcastMemberRpcOperation(member.getUuid(), frame),
                            address)
                    .setTryCount(1)
                    .setCallTimeout(timeoutMillis)
                    .setAsync()
                    .<byte[]>invoke()
                    .whenComplete(
                            (reply, failure) -> {
                                if (failure == null) {
                                    response.complete(reply);
                                } else {
                                    response.completeExceptionally(failure);
                                }
                            });
            response.orTimeout(timeoutMillis, TimeUnit.MILLISECONDS);
            return response;
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    @Override
    public int localPort() {
        return node.getThisAddress().getPort();
    }

    @Override
    public void close() {
        closed = true;
    }
}
