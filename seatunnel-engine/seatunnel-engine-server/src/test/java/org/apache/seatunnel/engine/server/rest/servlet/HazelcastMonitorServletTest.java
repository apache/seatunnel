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

package org.apache.seatunnel.engine.server.rest.servlet;

import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.TestUtils;
import org.apache.seatunnel.engine.server.operation.GetHazelcastMonitorOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class HazelcastMonitorServletTest {
    @Test
    void expiredDeadlineKeepsCompletedRepliesAndRejectsReplacement() throws IOException {
        Member slow = member(5801);
        Member ready = member(5802);
        String payload = new JsonObject().add("uuid", ready.getUuid().toString()).toString();
        CompletableFuture<String> pending = new CompletableFuture<>();
        Map<Member, Future<String>> requests = new LinkedHashMap<>();
        requests.put(slow, pending);
        requests.put(ready, CompletableFuture.completedFuture(payload));
        requests.put(member(5803), CompletableFuture.completedFuture(payload));
        requests.put(member(5804), null);
        requests.put(member(5805), CompletableFuture.completedFuture("invalid"));
        JsonArray rows = HazelcastMonitorServlet.collect(requests, System.nanoTime());
        assertEquals(5, rows.size());
        assertTrue(pending.isCancelled());
        assertEquals("timeout", rows.get(0).asObject().getString("error", ""));
        assertEquals("127.0.0.1:5801", rows.get(0).asObject().getString("address", ""));
        assertEquals(payload, rows.get(1).asObject().get("sample").toString());
        assertEquals("replaced", rows.get(2).asObject().getString("error", ""));
        assertEquals("dispatch", rows.get(3).asObject().getString("error", ""));
        assertEquals("unavailable", rows.get(4).asObject().getString("error", ""));
    }

    private Member member(int port) throws IOException {
        Member member = mock(Member.class);
        when(member.getUuid()).thenReturn(UUID.randomUUID());
        when(member.getAddress()).thenReturn(new Address("127.0.0.1", port));
        return member;
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void memberOperationReturnsCachedMetadataWithoutMapContents() throws Exception {
        HazelcastInstanceImpl instance =
                SeaTunnelServerStarter.createHazelcastInstance(
                        TestUtils.getClusterName("HazelcastMonitorServletTest"));
        try {
            await().atMost(60, TimeUnit.SECONDS).until(() -> instance.node.isMaster());
            instance.getMap(Constant.IMAP_RUNNING_JOB_INFO).put(1L, "private-configuration");
            String first = request(instance);
            JsonObject sample = Json.parse(first).asObject();
            assertFalse(first.contains("private-configuration"));
            assertEquals(
                    instance.node.getLocalMember().getUuid().toString(),
                    sample.getString("uuid", ""));
            assertTrue(sample.get("clusterSafe").isBoolean());
            assertTrue(
                    sample.get("stores")
                                    .asObject()
                                    .get(Constant.IMAP_RUNNING_JOB_INFO)
                                    .asObject()
                                    .get("engine_state_store_local_owned_entries")
                                    .asLong()
                            >= 1);
            assertTrue(
                    sample.get("executors")
                            .asObject()
                            .get("system")
                            .asObject()
                            .get("queue")
                            .isNumber());
            assertEquals(first, request(instance));
        } finally {
            instance.shutdown();
        }
    }

    private String request(HazelcastInstanceImpl instance) throws Exception {
        return NodeEngineUtil.<String>sendOperationToMemberNode(
                        instance.node.nodeEngine,
                        new GetHazelcastMonitorOperation(),
                        instance.node.getThisAddress())
                .get(30, TimeUnit.SECONDS);
    }
}
