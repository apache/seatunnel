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

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MemberRpcCallerTest {
    @Test
    void authorizesOneRegisteredTlsIdentityOnlyDuringDispatch() throws Exception {
        ZetaClusterBackend cluster = mock(ZetaClusterBackend.class);
        MemberEndpoint a = new MemberEndpoint("localhost", 1101);
        MemberEndpoint b = new MemberEndpoint("localhost", 1102);
        when(cluster.memberEndpoints()).thenReturn(Arrays.asList(a, b));
        when(cluster.rpcCertificateFingerprint(a)).thenThrow(new IllegalStateException("departed"));
        when(cluster.rpcCertificateFingerprint(b)).thenReturn("b");
        MemberRpcTransport.Handler handler =
                frame -> {
                    MemberRpcCaller.requireMember(cluster);
                    return CompletableFuture.completedFuture(frame);
                };
        byte[] frame = {};
        MemberRpcCaller.fromCertificate("b", handler, frame);
        assertThrows(
                SecurityException.class,
                () -> MemberRpcCaller.fromCertificate("unregistered", handler, frame));
        when(cluster.memberEndpoints())
                .thenReturn(Arrays.asList(b, new MemberEndpoint("localhost", 1103)));
        when(cluster.rpcCertificateFingerprint(new MemberEndpoint("localhost", 1103)))
                .thenReturn("b");
        assertThrows(
                SecurityException.class,
                () -> MemberRpcCaller.fromCertificate("b", handler, frame));
        assertThrows(SecurityException.class, () -> MemberRpcCaller.requireMember(cluster));
    }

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
        MemberRpcCaller.fromMember(member, handler, frame);
        assertThrows(
                SecurityException.class, () -> MemberRpcCaller.fromMember(member, handler, frame));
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
