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
import org.apache.seatunnel.engine.core.job.ExecutionAddress;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Verifies the member-collection contract of {@link
 * SystemMonitoringService#getSystemMonitoringInformationJsonValues()}: all members share one
 * deadline, and members whose metrics are not collected are still reported with their address and
 * an error marker instead of an anonymous empty object.
 */
public class BaseServiceHealthMetricsTest {

    private static ExecutionAddress address(int port) {
        return new ExecutionAddress("127.0.0.1", port);
    }

    private static CompletableFuture<String> future(String value) {
        CompletableFuture<String> future = new CompletableFuture<>();
        if (value != null) {
            future.complete(value);
        }
        return future;
    }

    private static void assertTimeoutEntry(
            ObjectNode entry, String expectedHost, int expectedPort) {
        Assertions.assertEquals(expectedHost, entry.get("host").asText());
        Assertions.assertEquals(expectedPort, entry.get("port").asInt());
        Assertions.assertEquals("timeout", entry.get("error").asText());
    }

    @Test
    public void testTimedOutMemberIsReportedWithAddressAndErrorMarker() throws Exception {
        Map<ExecutionAddress, Future<String>> futures = new LinkedHashMap<>();
        futures.put(address(5801), future(null));

        ArrayNode values =
                new SystemMonitoringService(() -> futures, () -> 1)
                        .getSystemMonitoringInformationJsonValues();

        Assertions.assertEquals(1, values.size());
        assertTimeoutEntry((ObjectNode) values.get(0), "127.0.0.1", 5801);
    }

    @Test
    public void testSharedDeadlineBoundsTotalWaitForAllMembers() throws Exception {
        Map<ExecutionAddress, Future<String>> futures = new LinkedHashMap<>();
        futures.put(address(5801), future(null));
        futures.put(address(5802), future(null));
        futures.put(address(5803), future(null));
        futures.put(
                address(5804),
                future("isMaster=true, host=127.0.0.1, port=5804, heap.memory.used=135.7M"));

        long startNanos = System.nanoTime();
        ArrayNode values =
                new SystemMonitoringService(() -> futures, () -> 1)
                        .getSystemMonitoringInformationJsonValues();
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
        Map<ExecutionAddress, Future<String>> futures = new LinkedHashMap<>();
        CompletableFuture<String> hanging = future(null);
        futures.put(address(5801), hanging);
        futures.put(address(5802), future("isMaster=true, host=127.0.0.1, port=5802"));

        Thread.currentThread().interrupt();
        try {
            ArrayNode values =
                    new SystemMonitoringService(() -> futures, () -> 1)
                            .getSystemMonitoringInformationJsonValues();
            Assertions.assertEquals(0, values.size());
            Assertions.assertTrue(hanging.isDone() && hanging.isCancelled());
        } finally {
            // the collector must have restored the interrupt flag; clear it for other tests
            Assertions.assertTrue(Thread.interrupted());
        }
    }

    @Test
    public void testFailedResponseIsReportedWithErrorMarker() throws Exception {
        Map<ExecutionAddress, Future<String>> futures = new LinkedHashMap<>();
        CompletableFuture<String> failed = future(null);
        failed.completeExceptionally(new RuntimeException("boom"));
        futures.put(address(5801), failed);

        ArrayNode values =
                new SystemMonitoringService(() -> futures, () -> 1)
                        .getSystemMonitoringInformationJsonValues();

        Assertions.assertEquals(1, values.size());
        ObjectNode entry = (ObjectNode) values.get(0);
        Assertions.assertEquals("127.0.0.1", entry.get("host").asText());
        Assertions.assertEquals(5801, entry.get("port").asInt());
        Assertions.assertEquals("execution-failure", entry.get("error").asText());
    }

    @Test
    public void testDispatchFailureIsReportedWithErrorMarker() throws Exception {
        Map<ExecutionAddress, Future<String>> futures = new LinkedHashMap<>();
        futures.put(address(5801), null);

        ArrayNode values =
                new SystemMonitoringService(() -> futures, () -> 1)
                        .getSystemMonitoringInformationJsonValues();

        Assertions.assertEquals(1, values.size());
        ObjectNode entry = (ObjectNode) values.get(0);
        Assertions.assertEquals("127.0.0.1", entry.get("host").asText());
        Assertions.assertEquals(5801, entry.get("port").asInt());
        Assertions.assertEquals("dispatch-failure", entry.get("error").asText());
    }
}
