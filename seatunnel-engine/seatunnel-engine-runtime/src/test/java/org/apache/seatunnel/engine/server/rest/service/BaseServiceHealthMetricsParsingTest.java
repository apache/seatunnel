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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.engine.core.job.ExecutionAddress;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.concurrent.atomic.AtomicLong;

public class BaseServiceHealthMetricsParsingTest {

    private SystemMonitoringService monitoringService;
    private ExecutionAddress memberAddress;
    private Method parseSystemMonitoringMetricsMethod;
    private Method shouldLogInvalidMetricsMethod;

    @BeforeEach
    void setUp() throws Exception {
        monitoringService = new SystemMonitoringService(java.util.Collections::emptyMap, () -> 1);
        memberAddress = new ExecutionAddress("127.0.0.1", 5801);
        parseSystemMonitoringMetricsMethod =
                SystemMonitoringService.class.getDeclaredMethod(
                        "parseSystemMonitoringMetrics", String.class, ExecutionAddress.class);
        parseSystemMonitoringMetricsMethod.setAccessible(true);
        shouldLogInvalidMetricsMethod =
                SystemMonitoringService.class.getDeclaredMethod("shouldLogInvalidMetrics");
        shouldLogInvalidMetricsMethod.setAccessible(true);
    }

    @Test
    void testParseSystemMonitoringMetricsNullInput() throws Exception {
        ObjectNode parsed =
                (ObjectNode)
                        parseSystemMonitoringMetricsMethod.invoke(
                                monitoringService, null, memberAddress);
        Assertions.assertEquals(0, parsed.size());
    }

    @Test
    void testParseSystemMonitoringMetricsIgnoreMalformedTokens() throws Exception {
        ObjectNode parsed =
                (ObjectNode)
                        parseSystemMonitoringMetricsMethod.invoke(
                                monitoringService, "a=1, broken, =x, c=", memberAddress);
        Assertions.assertEquals("1", parsed.path("a").asText(null));
        Assertions.assertEquals("", parsed.path("c").asText(null));
        Assertions.assertNull(parsed.get("broken"));
        Assertions.assertEquals(2, parsed.size());
    }

    @Test
    void testParseSystemMonitoringMetricsKeepCommaInsideValue() throws Exception {
        ObjectNode parsed =
                (ObjectNode)
                        parseSystemMonitoringMetricsMethod.invoke(
                                monitoringService,
                                "load.process=12,34%, heap.memory.used=1,2GB, connection.count=10",
                                memberAddress);
        Assertions.assertEquals("12,34%", parsed.path("load.process").asText(null));
        Assertions.assertEquals("1,2GB", parsed.path("heap.memory.used").asText(null));
        Assertions.assertEquals("10", parsed.path("connection.count").asText(null));
    }

    @Test
    void testMalformedMetricsWarningRateLimit() throws Exception {
        long originalLastLogTime = setLastInvalidMetricsLogTimeMs(0L);

        try {
            Assertions.assertTrue((boolean) shouldLogInvalidMetricsMethod.invoke(null));
            Assertions.assertFalse((boolean) shouldLogInvalidMetricsMethod.invoke(null));
        } finally {
            setLastInvalidMetricsLogTimeMs(originalLastLogTime);
        }
    }

    private static long setLastInvalidMetricsLogTimeMs(long value) {
        try {
            Field field =
                    SystemMonitoringService.class.getDeclaredField(
                            "LAST_INVALID_METRICS_LOG_TIME_MS");
            field.setAccessible(true);
            AtomicLong lastInvalidMetricsLogTimeMs = (AtomicLong) field.get(null);
            return lastInvalidMetricsLogTimeMs.getAndSet(value);
        } catch (ReflectiveOperationException e) {
            throw new RuntimeException("Failed to set LAST_INVALID_METRICS_LOG_TIME_MS", e);
        }
    }
}
