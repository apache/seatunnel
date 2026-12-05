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

package org.apache.seatunnel.engine.rpc;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MemberRpcCallerTest {
    @Test
    void rejectsAnAuthenticatedAddressAfterItLeavesTheCluster() throws Exception {
        ZetaClusterBackend cluster = mock(ZetaClusterBackend.class);
        MemberEndpoint member = new MemberEndpoint("localhost", 1101);
        when(cluster.containsMember(member.getHost(), member.getPort())).thenReturn(true, false);
        MemberRpcTransport.Handler handler =
                frame -> {
                    MemberRpcCaller.requireMember(cluster);
                    return CompletableFuture.completedFuture(frame);
                };
        byte[] frame = {};
        assertThrows(SecurityException.class, () -> MemberRpcCaller.requireMember(cluster));
        MemberRpcCaller.fromMember(member, handler, frame);
        assertThrows(
                SecurityException.class, () -> MemberRpcCaller.fromMember(member, handler, frame));
        assertThrows(SecurityException.class, () -> MemberRpcCaller.require(member));
    }

    @Test
    void nestedDispatchRestoresTheSenderAfterARejectedCommand() throws Exception {
        MemberEndpoint outer = new MemberEndpoint("localhost", 1101);
        MemberEndpoint inner = new MemberEndpoint("localhost", 1102);
        MemberRpcTransport.Handler checkOuter =
                frame -> {
                    MemberRpcCaller.require(outer);
                    return CompletableFuture.completedFuture(frame);
                };
        MemberRpcCaller.fromMember(
                outer,
                frame -> {
                    assertThrows(
                            SecurityException.class,
                            () -> MemberRpcCaller.fromMember(inner, checkOuter, frame));
                    return checkOuter.handle(frame);
                },
                new byte[0]);
        assertThrows(SecurityException.class, () -> MemberRpcCaller.require(outer));
    }

    @Test
    void electionChangesRevokeCoordinatorCommandsFromTheFormerMember() throws Exception {
        ZetaClusterBackend cluster = mock(ZetaClusterBackend.class);
        MemberEndpoint oldCoordinator = new MemberEndpoint("localhost", 1101);
        MemberEndpoint elected = new MemberEndpoint("localhost", 1102);
        when(cluster.coordinatorEndpoint()).thenReturn(oldCoordinator, elected);
        MemberRpcTransport.Handler handler =
                frame -> {
                    MemberRpcCaller.requireCoordinator(cluster);
                    return CompletableFuture.completedFuture(frame);
                };
        byte[] frame = {};
        MemberRpcCaller.fromMember(oldCoordinator, handler, frame);
        assertThrows(
                SecurityException.class,
                () -> MemberRpcCaller.fromMember(oldCoordinator, handler, frame));
        MemberRpcCaller.fromMember(elected, handler, frame);
    }
}
