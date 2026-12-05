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

package org.apache.seatunnel.engine.e2e.k8s;

import org.apache.seatunnel.engine.cluster.CoordinatorElection;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.ZetaMemberLauncher;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDeployment;
import org.apache.seatunnel.engine.server.rpc.MemberRpcServices;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.kubernetes.client.openapi.ApiException;
import io.kubernetes.client.openapi.apis.CoordinationV1Api;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Runs the independent Lease election against the Kubernetes API used by the E2E job. */
class KubernetesCoordinatorElectionIT {
    @TempDir Path directory;

    @Test
    void standaloneElectionIsInsufficientToLaunchAnEngineMember() {
        EngineConfig config = new EngineConfig();
        config.setClusterBackend("kubernetes");
        assertEquals("grpc", config.getRpcTransport());
        assertEquals("rocksdb", config.getStoreBackend());
        IllegalArgumentException unavailable =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                ZetaMemberLauncher.start(
                                        () -> config, null, new ResourceManagerDeployment()));
        assertEquals(
                "No complete member backend installed for kubernetes", unavailable.getMessage());
        config.setRpcTransport("hazelcast");
        assertThrows(IllegalArgumentException.class, config::validateBackends);
        config.setRpcTransport(null);
        config.setStoreBackend("hazelcast");
        assertThrows(IllegalArgumentException.class, config::validateBackends);
    }

    @Test
    void grpcComponentRequiresMemberCredentialsWithoutOpeningANativeTransport() {
        EngineConfig config = new EngineConfig();
        config.setClusterBackend("kubernetes");
        EngineMember member = mock(EngineMember.class);
        ZetaClusterBackend membership = mock(ZetaClusterBackend.class);
        when(member.getClusterBackend()).thenReturn(membership);
        when(membership.localEndpoint()).thenReturn(new MemberEndpoint("localhost", 5801));
        IllegalArgumentException failure =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> MemberRpcServices.open(member, config));
        assertTrue(failure.getMessage().contains("certificate-chain"), failure::getMessage);
        verify(member, never()).getMemberBindings();
    }

    @Test
    void defaultCredentialsUseAClusterScopedLease() throws Exception {
        String cluster = "lease-defaults-" + UUID.randomUUID();
        String leaseName =
                "seatunnel-" + UUID.nameUUIDFromBytes(cluster.getBytes(StandardCharsets.UTF_8));
        Path namespaceFile = Path.of("/var/run/secrets/kubernetes.io/serviceaccount/namespace");
        String namespace =
                Files.isRegularFile(namespaceFile)
                        ? Files.readString(namespaceFile).trim()
                        : "default";
        MemberEndpoint master = new MemberEndpoint("master", 5801);
        CoordinationV1Api leases =
                new CoordinationV1Api(io.kubernetes.client.util.Config.defaultClient());
        try (CoordinatorElection election =
                CoordinatorElection.provider("kubernetes").start(cluster, master, true, Map.of())) {
            Awaitility.await()
                    .atMost(Duration.ofMinutes(1))
                    .untilAsserted(
                            () -> {
                                assertTrue(election.isLocalCoordinator());
                                assertEquals(master, election.coordinatorEndpoint());
                                assertEquals(
                                        Integer.toString(master.getPort()),
                                        leases.readNamespacedLease(leaseName, namespace, null)
                                                .getMetadata()
                                                .getAnnotations()
                                                .get("seatunnel.apache.org/coordinator-port"));
                            });
        } finally {
            try {
                leases.deleteNamespacedLease(
                        leaseName, namespace, null, null, null, null, null, null);
            } catch (ApiException failure) {
                if (failure.getCode() != 404) {
                    throw failure;
                }
            }
        }
    }

    @Test
    void observerTracksTheNewLeaseHolderAfterThePreviousHolderLosesWriteAccess() throws Exception {
        MemberEndpoint first = new MemberEndpoint("first", 5801);
        MemberEndpoint second = new MemberEndpoint("second", 5802);
        try (LeaseTestNamespace ns = new LeaseTestNamespace(directory)) {
            Map<String, String> firstOptions = options(ns, "first");
            Map<String, String> secondOptions = options(ns, "second");
            Map<String, String> observerOptions = options(ns, "observer");
            ns.allowElection("first");
            // Even a service account allowed to update the Lease must respect its worker role.
            ns.allowElection("observer");
            CoordinatorElection.Provider provider = CoordinatorElection.provider("kubernetes");
            try (CoordinatorElection a = provider.start(ns.name, first, true, firstOptions);
                    CoordinatorElection b = provider.start(ns.name, second, true, secondOptions);
                    CoordinatorElection observer =
                            provider.start(
                                    ns.name,
                                    new MemberEndpoint("worker", 5803),
                                    false,
                                    observerOptions)) {
                awaitLeader(ns, first, a, b, observer);
                ns.allowElection("second");
                ns.stopRenewals("first");
                awaitLeader(ns, second, b, a, observer);
            }
        }
    }

    private static Map<String, String> options(LeaseTestNamespace ns, String account)
            throws Exception {
        return Map.of(
                "namespace",
                ns.name,
                "lease-name",
                LeaseTestNamespace.LEASE,
                "kubeconfig",
                ns.account(account).toString());
    }

    private static void awaitLeader(
            LeaseTestNamespace ns,
            MemberEndpoint endpoint,
            CoordinatorElection leader,
            CoordinatorElection standby,
            CoordinatorElection observer) {
        Awaitility.await()
                .atMost(Duration.ofMinutes(2))
                .untilAsserted(
                        () -> {
                            assertEquals(Integer.toString(endpoint.getPort()), ns.leasePort());
                            assertTrue(leader.isLocalCoordinator());
                            assertFalse(standby.isLocalCoordinator());
                            assertFalse(observer.isLocalCoordinator());
                            assertEquals(endpoint, standby.coordinatorEndpoint());
                            assertEquals(endpoint, observer.coordinatorEndpoint());
                        });
    }
}
