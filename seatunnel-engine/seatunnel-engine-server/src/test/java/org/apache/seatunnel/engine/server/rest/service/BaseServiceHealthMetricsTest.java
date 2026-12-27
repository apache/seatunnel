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

package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;

import java.net.UnknownHostException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Verifies the member-collection contract of {@link
 * BaseService#getSystemMonitoringInformationJsonValues()}: all members share one deadline, and
 * members whose metrics are not collected are still reported with their address and an error marker
 * instead of an anonymous empty object.
 */
public class BaseServiceHealthMetricsTest {

    private static Address address(int port) throws UnknownHostException {
        return new Address("127.0.0.1", port);
    }

    private static CompletableFuture<String> future(String value) {
        CompletableFuture<String> future = new CompletableFuture<>();
        if (value != null) {
            future.complete(value);
        }
        return future;
    }

    private static Member member(String uuid, boolean local, Map<String, String> tags) {
        Member member = Mockito.mock(Member.class);
        Mockito.when(member.getUuid()).thenReturn(UUID.fromString(uuid));
        Mockito.when(member.localMember()).thenReturn(local);
        Mockito.when(member.getAttributes()).thenReturn(tags);
        return member;
    }

    /** Avoids the live SeaTunnelServer config lookup by pinning a short timeout. */
    private static final class TestService extends BaseService {

        private TestService() {
            super((org.apache.seatunnel.engine.server.rest.RestNodeContext) null);
        }

        @Override
        int getHealthMetricsTimeoutSeconds() {
            return 1;
        }
    }

    private static void assertTimeoutEntry(
            ObjectNode entry, String expectedHost, int expectedPort) {
        Assertions.assertEquals(expectedHost, entry.get("host").asText());
        Assertions.assertEquals(expectedPort, entry.get("port").asInt());
        Assertions.assertEquals("timeout", entry.get("error").asText());
    }

    @Test
    public void testTimedOutMemberIsReportedWithAddressAndErrorMarker() throws Exception {
        Map<Address, CompletableFuture<String>> futures = new LinkedHashMap<>();
        futures.put(address(5801), future(null));

        ArrayNode values = new TestService().collectHealthMetrics(futures);

        Assertions.assertEquals(1, values.size());
        assertTimeoutEntry((ObjectNode) values.get(0), "127.0.0.1", 5801);
    }

    @Test
    public void testSharedDeadlineBoundsTotalWaitForAllMembers() throws Exception {
        Map<Address, CompletableFuture<String>> futures = new LinkedHashMap<>();
        futures.put(address(5801), future(null));
        futures.put(address(5802), future(null));
        futures.put(address(5803), future(null));
        futures.put(
                address(5804),
                future("isMaster=true, host=127.0.0.1, port=5804, heap.memory.used=135.7M"));

        long startNanos = System.nanoTime();
        ArrayNode values = new TestService().collectHealthMetrics(futures);
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

        Assertions.assertEquals(4, values.size());
        assertTimeoutEntry((ObjectNode) values.get(0), "127.0.0.1", 5801);
        assertTimeoutEntry((ObjectNode) values.get(1), "127.0.0.1", 5802);
        assertTimeoutEntry((ObjectNode) values.get(2), "127.0.0.1", 5803);
        ObjectNode collected = (ObjectNode) values.get(3);
        Assertions.assertEquals("true", collected.get("isMaster").asText());
        Assertions.assertEquals("135.7M", collected.get("heap.memory.used").asText());
        // a per-member deadline would wait 3 x timeout for the three hanging members
        Assertions.assertTrue(
                elapsedMillis < 2400,
                "shared deadline should bound the total wait, took " + elapsedMillis + "ms");
    }

    @Test
    public void testInterruptStopsWaitingForRemainingMembers() throws Exception {
        Map<Address, CompletableFuture<String>> futures = new LinkedHashMap<>();
        CompletableFuture<String> hanging = future(null);
        futures.put(address(5801), hanging);
        futures.put(address(5802), future("isMaster=true, host=127.0.0.1, port=5802"));

        Thread.currentThread().interrupt();
        try {
            ArrayNode values = new TestService().collectHealthMetrics(futures);
            Assertions.assertEquals(0, values.size());
            Assertions.assertTrue(hanging.isDone() && hanging.isCancelled());
        } finally {
            // the collector must have restored the interrupt flag; clear it for other tests
            Assertions.assertTrue(Thread.interrupted());
        }
    }

    @Test
    public void testFailedResponseIsReportedWithErrorMarker() throws Exception {
        Map<Address, CompletableFuture<String>> futures = new LinkedHashMap<>();
        CompletableFuture<String> failed = future(null);
        failed.completeExceptionally(new RuntimeException("boom"));
        futures.put(address(5801), failed);

        ArrayNode values = new TestService().collectHealthMetrics(futures);

        Assertions.assertEquals(1, values.size());
        ObjectNode entry = (ObjectNode) values.get(0);
        Assertions.assertEquals("127.0.0.1", entry.get("host").asText());
        Assertions.assertEquals(5801, entry.get("port").asInt());
        Assertions.assertEquals("execution-failure", entry.get("error").asText());
    }

    @Test
    public void testDispatchFailureIsReportedWithErrorMarker() throws Exception {
        Map<Address, CompletableFuture<String>> futures = new LinkedHashMap<>();
        futures.put(address(5801), null);

        ArrayNode values = new TestService().collectHealthMetrics(futures);

        Assertions.assertEquals(1, values.size());
        ObjectNode entry = (ObjectNode) values.get(0);
        Assertions.assertEquals("127.0.0.1", entry.get("host").asText());
        Assertions.assertEquals(5801, entry.get("port").asInt());
        Assertions.assertEquals("dispatch-failure", entry.get("error").asText());
    }

    /**
     * The Web UI tag editor targets a member by UUID and only enables editing for the member that
     * served the request, so every entry must carry uuid, localMember and tags, including entries
     * for members that timed out.
     */
    @Test
    public void testMemberIdentityIsAppendedToCollectedAndTimedOutEntries() throws Exception {
        String localUuid = "11111111-1111-1111-1111-111111111111";
        String remoteUuid = "22222222-2222-2222-2222-222222222222";
        Map<Address, CompletableFuture<String>> futures = new LinkedHashMap<>();
        futures.put(address(5801), future("isMaster=false, host=127.0.0.1, port=5801"));
        futures.put(address(5802), future(null));
        Map<Address, Member> members = new LinkedHashMap<>();
        members.put(address(5801), member(localUuid, true, Collections.singletonMap("zone", "a")));
        members.put(address(5802), member(remoteUuid, false, Collections.emptyMap()));

        ArrayNode values = new TestService().collectHealthMetrics(futures, members);

        Assertions.assertEquals(2, values.size());
        ObjectNode local = (ObjectNode) values.get(0);
        Assertions.assertEquals("false", local.get("isMaster").asText());
        Assertions.assertEquals(localUuid, local.get("uuid").asText());
        Assertions.assertTrue(local.get("localMember").asBoolean());
        Assertions.assertEquals("a", local.get("tags").get("zone").asText());
        ObjectNode remote = (ObjectNode) values.get(1);
        assertTimeoutEntry(remote, "127.0.0.1", 5802);
        Assertions.assertEquals(remoteUuid, remote.get("uuid").asText());
        Assertions.assertFalse(remote.get("localMember").asBoolean());
        Assertions.assertEquals(0, remote.get("tags").size());
    }

    @Test
    public void testEntriesWithoutKnownMemberCarryNoIdentity() throws Exception {
        Map<Address, CompletableFuture<String>> futures = new LinkedHashMap<>();
        futures.put(address(5801), future("isMaster=true, host=127.0.0.1, port=5801"));

        ArrayNode values = new TestService().collectHealthMetrics(futures);

        Assertions.assertEquals(1, values.size());
        ObjectNode entry = (ObjectNode) values.get(0);
        Assertions.assertEquals("true", entry.get("isMaster").asText());
        Assertions.assertNull(entry.get("uuid"));
        Assertions.assertNull(entry.get("localMember"));
        Assertions.assertNull(entry.get("tags"));
    }
}
