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

package org.apache.seatunnel.engine.cluster.kubernetes;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.kubernetes.client.openapi.ApiClient;
import io.kubernetes.client.openapi.ApiException;
import io.kubernetes.client.openapi.apis.CoordinationV1Api;
import io.kubernetes.client.openapi.models.V1Lease;
import io.kubernetes.client.openapi.models.V1LeaseSpec;
import io.kubernetes.client.openapi.models.V1ObjectMeta;

import java.time.OffsetDateTime;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KubernetesCoordinatorElectionTest {
    private static final String NS = "jobs";
    private static final String NAME = "engine";
    private static final MemberEndpoint LOCAL = new MemberEndpoint("a", 5801);
    private static final MemberEndpoint PEER = new MemberEndpoint("b", 5802);
    private final AtomicLong clock = new AtomicLong();
    private final CoordinationV1Api api = mock(CoordinationV1Api.class);
    private KubernetesCoordinatorElection election;

    private void start(boolean eligible) {
        when(api.getApiClient()).thenReturn(new ApiClient());
        election = new KubernetesCoordinatorElection(api, NS, NAME, LOCAL, eligible, clock::get);
    }

    @AfterEach
    void close() {
        election.close();
    }

    @Test
    void leadershipExpiresLocallyDuringApiOutageEvenWithNoFurtherPolls() throws Exception {
        start(true);
        when(api.readNamespacedLease(NAME, NS, null))
                .thenThrow(new ApiException(404, "absent"), new ApiException(503, "unavailable"));
        election.poll();
        assertTrue(election.isLocalCoordinator());
        assertEquals(LOCAL, election.coordinatorEndpoint());
        clock.set(TimeUnit.SECONDS.toNanos(9));
        election.poll();
        assertTrue(election.isLocalCoordinator());
        clock.set(TimeUnit.SECONDS.toNanos(10));
        assertFalse(election.isLocalCoordinator());
        assertNull(election.coordinatorEndpoint());
    }

    @Test
    void readOnlyWorkerNeverCreatesOrTakesOverAnExpiredLease() throws Exception {
        start(false);
        V1Lease peer = peerLease();
        when(api.readNamespacedLease(NAME, NS, null))
                .thenThrow(new ApiException(404, "absent"))
                .thenReturn(peer);
        election.poll();
        assertNull(election.coordinatorEndpoint());
        election.poll();
        assertEquals(PEER, election.coordinatorEndpoint());
        clock.set(TimeUnit.MINUTES.toNanos(1));
        election.poll();
        assertNull(election.coordinatorEndpoint());
        assertFalse(election.isLocalCoordinator());
        verify(api, never()).createNamespacedLease(anyString(), any(), any(), any(), any(), any());
        verify(api, never())
                .replaceNamespacedLease(
                        anyString(), anyString(), any(), any(), any(), any(), any());
    }

    @Test
    void aRenewalExtendsTheObservationAndAConflictingTakeoverNeverGrantsLeadership()
            throws Exception {
        start(true);
        V1Lease peer = peerLease();
        when(api.readNamespacedLease(NAME, NS, null)).thenReturn(peer);
        election.poll();
        clock.set(TimeUnit.SECONDS.toNanos(14));
        peer.getSpec().renewTime(peer.getSpec().getRenewTime().plusSeconds(1));
        election.poll();
        clock.set(TimeUnit.SECONDS.toNanos(25));
        election.poll();
        assertEquals(PEER, election.coordinatorEndpoint());
        clock.set(TimeUnit.SECONDS.toNanos(30));
        when(api.replaceNamespacedLease(
                        eq(NAME), eq(NS), any(), isNull(), isNull(), isNull(), isNull()))
                .thenAnswer(
                        call -> {
                            V1Lease update = call.getArgument(2);
                            assertEquals("42", update.getMetadata().getResourceVersion());
                            assertNotEquals(
                                    "previous-incarnation", update.getSpec().getHolderIdentity());
                            assertEquals(4, update.getSpec().getLeaseTransitions());
                            throw new ApiException(409, "changed");
                        });
        election.poll();
        assertFalse(election.isLocalCoordinator());
        assertNull(election.coordinatorEndpoint());
        verify(api)
                .replaceNamespacedLease(
                        eq(NAME), eq(NS), any(), isNull(), isNull(), isNull(), isNull());
    }

    @Test
    void anUnreadablePeerEndpointClearsThePreviousRoute() throws Exception {
        start(false);
        V1Lease peer = peerLease();
        when(api.readNamespacedLease(NAME, NS, null)).thenReturn(peer);
        election.poll();
        assertEquals(PEER, election.coordinatorEndpoint());
        peer.getMetadata().putAnnotationsItem(KubernetesCoordinatorElection.PORT, "unknown");
        election.poll();
        assertNull(election.coordinatorEndpoint());
    }

    private V1Lease peerLease() {
        return new V1Lease()
                .metadata(
                        new V1ObjectMeta()
                                .name(NAME)
                                .namespace(NS)
                                .uid("uid")
                                .resourceVersion("42")
                                .putAnnotationsItem(
                                        KubernetesCoordinatorElection.HOST, PEER.getHost())
                                .putAnnotationsItem(
                                        KubernetesCoordinatorElection.PORT,
                                        Integer.toString(PEER.getPort())))
                .spec(
                        new V1LeaseSpec()
                                .holderIdentity("previous-incarnation")
                                .leaseDurationSeconds(15)
                                .leaseTransitions(3)
                                .renewTime(OffsetDateTime.parse("2024-01-01T00:00:00Z")));
    }
}
