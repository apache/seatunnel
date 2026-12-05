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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.protocol.MemberClientProtocol;
import org.apache.seatunnel.engine.protocol.MemberClientProtocol.Command;
import org.apache.seatunnel.engine.protocol.MemberRpcFrame;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;
import org.apache.seatunnel.engine.server.EngineMember;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.lang.reflect.Type;
import java.net.ProtocolException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/** Passes typed job operations from the SDK ingress member to the selected coordinator. */
@Slf4j
public final class MemberClientGateway {
    private final MemberRpcTransport carrier;
    private final Function<MemberEndpoint, MemberEndpoint> endpoints;

    MemberClientGateway(
            MemberRpcTransport carrier, Function<MemberEndpoint, MemberEndpoint> endpoints) {
        this.carrier = carrier;
        this.endpoints = endpoints;
    }

    /**
     * Sends once to the coordinator chosen by the admitting member. The reply type comes from the
     * local command definition, so a peer cannot choose which class the recipient constructs.
     */
    public CompletableFuture<Object> request(
            MemberEndpoint coordinator,
            Command command,
            MemberRpcFrame.Writer body,
            Type replyType) {
        try {
            byte[] frame = MemberRpcFrame.encode(MemberClientProtocol.MAGIC, command.id, body);
            return carrier.request(endpoints.apply(coordinator), frame)
                    .thenApply(
                            bytes -> {
                                try {
                                    MemberRpcFrame.Reader reply =
                                            MemberRpcFrame.open(bytes, MemberClientProtocol.MAGIC);
                                    if (reply.command() != command.id) {
                                        throw new ProtocolException(
                                                "Unexpected forwarded job reply for " + command);
                                    }
                                    byte[] json = MemberRpcFrame.readBytes(reply.input());
                                    reply.end();
                                    return replyType == Void.class
                                            ? null
                                            : MemberObservabilityGateway.JSON.fromJson(
                                                    new String(json, StandardCharsets.UTF_8),
                                                    replyType);
                                } catch (IOException failure) {
                                    throw new CompletionException(failure);
                                }
                            });
        } catch (Exception failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    static CompletionStage<byte[]> handle(EngineMember member, byte[] frame) throws Exception {
        MemberRpcFrame.Reader request = MemberRpcFrame.open(frame, MemberClientProtocol.MAGIC);
        Command command = Command.fromId(request.command());
        Callable<CompletionStage<?>> action =
                ForwardedClientCalls.decode(member, command, request.input());
        request.end();
        if (!member.isMasterNode()) {
            throw member.getClusterBackend()
                    .coordinatorUnavailable("Forwarded job request reached a former coordinator");
        }
        log.debug("Handling forwarded SDK command {}", command);
        return action.call()
                .thenApply(
                        result -> {
                            try {
                                return MemberRpcFrame.encode(
                                        MemberClientProtocol.MAGIC,
                                        command.id,
                                        out ->
                                                MemberRpcFrame.writeBytes(
                                                        out,
                                                        MemberObservabilityGateway.JSON
                                                                .toJson(result)
                                                                .getBytes(StandardCharsets.UTF_8)));
                            } catch (IOException failure) {
                                throw new CompletionException(failure);
                            }
                        });
    }
}
