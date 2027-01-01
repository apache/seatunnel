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

package org.apache.seatunnel.connectors.seatunnel.clevertap.source.config;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.common.utils.JsonUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

public class CleverTapSourceParameterTest {

    private static Map<String, Object> validOptions() {
        Map<String, Object> options = new HashMap<>();
        options.put("account_id", "ACCOUNT");
        options.put("passcode", "SECRET");
        options.put("event_name", "App Launched");
        options.put("from_date", 20240101);
        options.put("to_date", 20240131);
        return options;
    }

    private static CleverTapSourceParameter build(Map<String, Object> options) {
        CleverTapSourceParameter parameter = new CleverTapSourceParameter();
        parameter.buildWithConfig(ReadonlyConfig.fromMap(options));
        return parameter;
    }

    @Test
    public void testBuildCursorRequest() throws Exception {
        Map<String, Object> options = validOptions();
        options.put("region", "IN1");
        options.put("batch_size", 1000);
        Map<String, String> headers = new HashMap<>();
        headers.put("X-Test", "value");
        headers.put("x-clevertap-passcode", "ignored");
        options.put("headers", headers);

        CleverTapSourceParameter parameter = build(options);

        Assertions.assertEquals("https://in1.api.clevertap.com/1/events.json", parameter.getUrl());
        Assertions.assertEquals(1000, parameter.getPageSize());
        Assertions.assertEquals("ACCOUNT", parameter.getHeaders().get("X-CleverTap-Account-Id"));
        Assertions.assertEquals("SECRET", parameter.getHeaders().get("X-CleverTap-Passcode"));
        Assertions.assertEquals("application/json", parameter.getHeaders().get("Content-Type"));
        Assertions.assertEquals("value", parameter.getHeaders().get("X-Test"));
        Assertions.assertFalse(parameter.getHeaders().containsKey("x-clevertap-passcode"));
        JsonNode body = JsonUtils.stringToJsonNode(parameter.getBody());
        Assertions.assertEquals("App Launched", body.get("event_name").asText());
        Assertions.assertEquals(20240101, body.get("from").asInt());
        Assertions.assertEquals(20240131, body.get("to").asInt());
    }

    @Test
    public void testDefaultHostAndBatchSize() {
        CleverTapSourceParameter parameter = build(validOptions());

        Assertions.assertEquals("https://api.clevertap.com/1/events.json", parameter.getUrl());
        Assertions.assertEquals(500, parameter.getPageSize());
    }

    @Test
    public void testBaseUrlOverridesRegion() {
        Map<String, Object> options = validOptions();
        options.put("region", "us1");
        options.put("base_url", "http://localhost:8099/");

        Assertions.assertEquals("http://localhost:8099/1/events.json", build(options).getUrl());
    }

    @Test
    public void testRejectInvalidValues() {
        Map<String, Object> badDate = validOptions();
        badDate.put("from_date", 20240230);
        Assertions.assertThrows(IllegalArgumentException.class, () -> build(badDate));

        Map<String, Object> reversed = validOptions();
        reversed.put("from_date", 20240201);
        reversed.put("to_date", 20240101);
        Assertions.assertThrows(IllegalArgumentException.class, () -> build(reversed));

        Map<String, Object> tooBig = validOptions();
        tooBig.put("batch_size", 5001);
        Assertions.assertThrows(IllegalArgumentException.class, () -> build(tooBig));

        Map<String, Object> badRegion = validOptions();
        badRegion.put("region", "evil.example.com/x");
        Assertions.assertThrows(IllegalArgumentException.class, () -> build(badRegion));

        Map<String, Object> blank = validOptions();
        blank.put("passcode", " ");
        Assertions.assertThrows(IllegalArgumentException.class, () -> build(blank));
    }

    @Test
    public void testStreamingOptionsAndOptionalToDate() {
        Map<String, Object> options = validOptions();
        options.remove("to_date");
        options.put("timezone", "Asia/Kolkata");
        options.put("lookback_seconds", 300);
        options.put("poll_interval_millis", 120000);

        CleverTapSourceParameter parameter = build(options);

        Assertions.assertNull(parameter.getToDate());
        Assertions.assertEquals("Asia/Kolkata", parameter.getZone().getId());
        Assertions.assertEquals(300, parameter.getLookbackSeconds());
        Assertions.assertEquals(120000, parameter.getPollIntervalMillis());
        Assertions.assertEquals(60000, build(validOptions()).getPollIntervalMillis());
    }

    @Test
    public void testRejectInvalidStreamingValues() {
        Map<String, Object> badZone = validOptions();
        badZone.put("timezone", "Mars/Olympus");
        Assertions.assertThrows(IllegalArgumentException.class, () -> build(badZone));

        Map<String, Object> negativeLookback = validOptions();
        negativeLookback.put("lookback_seconds", -1);
        Assertions.assertThrows(IllegalArgumentException.class, () -> build(negativeLookback));

        Map<String, Object> negativeInterval = validOptions();
        negativeInterval.put("poll_interval_millis", -5);
        Assertions.assertThrows(IllegalArgumentException.class, () -> build(negativeInterval));
    }
}
