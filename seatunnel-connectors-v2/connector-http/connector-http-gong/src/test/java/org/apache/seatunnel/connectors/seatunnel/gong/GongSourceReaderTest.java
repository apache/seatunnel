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

package org.apache.seatunnel.connectors.seatunnel.gong;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.gong.config.GongSourceParameter;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import okhttp3.mockwebserver.SocketPolicy;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class GongSourceReaderTest {

    private GongSourceReader newReader(MockWebServer server, int retry) {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("base_url", server.url("/").toString());
        configMap.put("access_key", "test-key");
        configMap.put("access_key_secret", "test-secret");
        configMap.put("from_date_time", "2026-12-01T00:00:00Z");
        configMap.put("to_date_time", "2026-12-08T00:00:00Z");
        configMap.put("retry", retry);
        configMap.put("retry_backoff_multiplier_ms", 10);
        configMap.put("retry_backoff_max_ms", 50);
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        GongSourceParameter parameter = new GongSourceParameter();
        parameter.buildWithConfig(config);
        return new GongSourceReader(parameter, null, null, null, null, null);
    }

    @Test
    public void testRetryOn429And5xx() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setResponseCode(429));
            server.enqueue(new MockResponse().setResponseCode(500));
            server.enqueue(new MockResponse().setResponseCode(200).setBody("{\"calls\":[]}"));
            server.start();
            GongSourceReader reader = newReader(server, 3);
            reader.open();
            try {
                Assertions.assertEquals(200, reader.executeRequest().getCode());
                Assertions.assertEquals(3, server.getRequestCount());
                RecordedRequest first = server.takeRequest();
                Assertions.assertTrue(first.getHeader("Authorization").startsWith("Basic "));
                Assertions.assertTrue(first.getPath().startsWith("/v2/calls?"));
                Assertions.assertTrue(first.getPath().contains("fromDateTime="));
                Assertions.assertTrue(first.getPath().contains("toDateTime="));
            } finally {
                reader.close();
            }
        }
    }

    @Test
    public void testNoRetryOn401() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setResponseCode(401).setBody("{\"errors\":[]}"));
            server.start();
            GongSourceReader reader = newReader(server, 3);
            reader.open();
            try {
                Assertions.assertEquals(401, reader.executeRequest().getCode());
                Assertions.assertEquals(1, server.getRequestCount());
            } finally {
                reader.close();
            }
        }
    }

    @Test
    public void testGivesUpAfterRetries() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            for (int i = 0; i < 4; i++) {
                server.enqueue(
                        new MockResponse()
                                .setResponseCode(500)
                                .setBody(
                                        i < 3
                                                ? "{\"requestId\":\"req-early\",\"errors\":[\"early failure\"]}"
                                                : "{\"requestId\":\"req-final\",\"errors\":[\"final failure test-secret\"]}"));
            }
            server.start();
            GongSourceReader reader = newReader(server, 3);
            reader.open();
            try {
                RuntimeException ex =
                        Assertions.assertThrows(
                                RuntimeException.class, () -> reader.executeRequest());
                Assertions.assertTrue(ex.getMessage().contains("HTTP 500"));
                Assertions.assertTrue(ex.getMessage().contains("req-final"));
                Assertions.assertTrue(ex.getMessage().contains("final failure"));
                Assertions.assertFalse(ex.getMessage().contains("req-early"));
                Assertions.assertFalse(ex.getMessage().contains("test-secret"));
                Assertions.assertEquals(4, server.getRequestCount());
            } finally {
                reader.close();
            }
        }
    }

    @Test
    public void testTransportRetriesPacedToThreePerSecond() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(
                    new MockResponse().setSocketPolicy(SocketPolicy.DISCONNECT_AFTER_REQUEST));
            server.enqueue(
                    new MockResponse().setSocketPolicy(SocketPolicy.DISCONNECT_AFTER_REQUEST));
            server.enqueue(new MockResponse().setResponseCode(200).setBody("{}"));
            server.enqueue(new MockResponse().setResponseCode(200).setBody("{}"));
            server.enqueue(new MockResponse().setResponseCode(200).setBody("{}"));
            server.start();
            GongSourceReader reader = newReader(server, 3);
            reader.open();
            try {
                long start = System.currentTimeMillis();
                Assertions.assertEquals(200, reader.executeRequest().getCode());
                long elapsed = System.currentTimeMillis() - start;
                Assertions.assertTrue(server.getRequestCount() >= 3, "transport retries expected");
                Assertions.assertTrue(
                        elapsed >= 600, "every wire attempt must be paced, elapsed=" + elapsed);
            } finally {
                reader.close();
            }
        }
    }

    @Test
    public void testExhausted5xxIncludesSanitizedRequestIdAndErrors() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            String body =
                    "{\"requestId\":\"req-123\",\"errors\":[\"upstream boom\","
                            + "\"bad <tag> test-secret\"]}";
            for (int i = 0; i < 4; i++) {
                server.enqueue(new MockResponse().setResponseCode(500).setBody(body));
            }
            server.start();
            GongSourceReader reader = newReader(server, 3);
            reader.open();
            try {
                RuntimeException ex =
                        Assertions.assertThrows(
                                RuntimeException.class, () -> reader.executeRequest());
                Assertions.assertTrue(
                        ex.getMessage().contains("requestId=req-123"), ex.getMessage());
                Assertions.assertTrue(ex.getMessage().contains("upstream boom"), ex.getMessage());
                Assertions.assertFalse(ex.getMessage().contains("test-secret"), ex.getMessage());
                Assertions.assertFalse(ex.getMessage().contains("<tag>"), ex.getMessage());
            } finally {
                reader.close();
            }
        }
    }

    @Test
    public void testInterruptedBackoffRestoresFlag() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setResponseCode(429));
            server.start();
            GongSourceReader reader = newReader(server, 3);
            reader.open();

            Thread.currentThread().interrupt();
            try {
                reader.executeRequest();
                Assertions.fail("Expected exception due to thread interruption");
            } catch (Exception e) {
                Assertions.assertTrue(
                        Thread.currentThread().isInterrupted(), "Interrupt flag must be restored");
                String msg = String.valueOf(e.getMessage());
                Assertions.assertFalse(
                        msg.contains("test-secret"), "Message must not contain token");
                Assertions.assertFalse(
                        msg.contains("Authorization"), "Message must not contain Authorization");
            } finally {
                Thread.interrupted();
                reader.close();
            }
        }
    }

    @Test
    public void testTwoPageCursorPagination() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(
                    new MockResponse()
                            .setResponseCode(200)
                            .setBody(
                                    "{\"calls\":[{\"id\":\"call-1\"}],\"records\":{\"cursor\":\"cursor-2\"}}"));
            server.enqueue(
                    new MockResponse()
                            .setResponseCode(200)
                            .setBody("{\"calls\":[{\"id\":\"call-2\"}],\"records\":{}}"));
            server.start();
            Assertions.assertEquals(Arrays.asList("call-1", "call-2"), drainCallIds(server));
            Assertions.assertEquals(2, server.getRequestCount());
            server.takeRequest();
            RecordedRequest second = server.takeRequest();
            Assertions.assertTrue(second.getPath().contains("cursor=cursor-2"), second.getPath());
        }
    }

    @Test
    public void testRestartReplaysFullWindowWithDuplicates() throws Exception {
        String page1 = "{\"calls\":[{\"id\":\"call-1\"}],\"records\":{\"cursor\":\"cursor-2\"}}";
        String page2 = "{\"calls\":[{\"id\":\"call-2\"}],\"records\":{}}";
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setResponseCode(200).setBody(page1));
            server.enqueue(new MockResponse().setResponseCode(200).setBody(page2));
            server.enqueue(new MockResponse().setResponseCode(200).setBody(page1));
            server.enqueue(new MockResponse().setResponseCode(200).setBody(page2));
            server.start();
            List<String> firstScan = drainCallIds(server);
            // No checkpoint resume in v1: a restarted reader replays the same bounded
            // window from the first page, so rows are emitted again and the sink must
            // deduplicate by call id.
            List<String> replayScan = drainCallIds(server);
            Assertions.assertEquals(Arrays.asList("call-1", "call-2"), firstScan);
            Assertions.assertEquals(firstScan, replayScan);
            Assertions.assertEquals(4, server.getRequestCount());
        }
    }

    @Test
    public void testRequestsPacedToThreePerSecond() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setResponseCode(200).setBody("{}"));
            server.enqueue(new MockResponse().setResponseCode(200).setBody("{}"));
            server.start();
            GongSourceReader reader = newReader(server, 0);
            reader.open();
            try {
                long startNanos = System.nanoTime();
                reader.executeRequest();
                reader.executeRequest();
                long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000L;
                Assertions.assertTrue(
                        elapsedMillis >= 300L,
                        "two request starts must be paced, elapsed=" + elapsedMillis);
            } finally {
                reader.close();
            }
        }
    }

    private List<String> drainCallIds(MockWebServer server) throws Exception {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("base_url", server.url("/").toString());
        configMap.put("access_key", "test-key");
        configMap.put("access_key_secret", "test-secret");
        configMap.put("from_date_time", "2026-12-01T00:00:00Z");
        configMap.put("to_date_time", "2026-12-08T00:00:00Z");
        GongSource source = new GongSource(ReadonlyConfig.fromMap(configMap));
        SourceReader.Context readerContext =
                (SourceReader.Context)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {SourceReader.Context.class},
                                (proxy, method, args) ->
                                        "getBoundedness".equals(method.getName())
                                                ? Boundedness.BOUNDED
                                                : null);
        AbstractSingleSplitReader<SeaTunnelRow> reader =
                source.createReader(new SingleSplitReaderContext(readerContext));
        List<String> ids = new ArrayList<>();
        Collector<SeaTunnelRow> collector =
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow row) {
                        ids.add(String.valueOf(row.getField(0)));
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return this;
                    }
                };
        reader.open();
        try {
            reader.pollNext(collector);
        } finally {
            reader.close();
        }
        return ids;
    }

    @Test
    public void testCustomBackoffHonoredWithoutExplicitRetry() {
        HashMap<String, Object> configMap = new HashMap<>();
        configMap.put("access_key", "test-key");
        configMap.put("access_key_secret", "test-secret");
        configMap.put("from_date_time", "2026-12-01T00:00:00Z");
        configMap.put("to_date_time", "2026-12-08T00:00:00Z");
        configMap.put("base_url", "https://example.api.gong.io");
        configMap.put("retry_backoff_multiplier_ms", 2000);
        configMap.put("retry_backoff_max_ms", 3000);
        GongSourceParameter parameter = new GongSourceParameter();
        parameter.buildWithConfig(ReadonlyConfig.fromMap(configMap));

        Assertions.assertEquals(3, parameter.getRetry());
        Assertions.assertEquals(2000, parameter.getRetryBackoffMultiplierMillis());
        Assertions.assertEquals(3000, parameter.getRetryBackoffMaxMillis());
    }

    @Test
    public void testDefaultBackoffWhenNothingConfigured() {
        HashMap<String, Object> configMap = new HashMap<>();
        configMap.put("access_key", "test-key");
        configMap.put("access_key_secret", "test-secret");
        configMap.put("from_date_time", "2026-12-01T00:00:00Z");
        configMap.put("to_date_time", "2026-12-08T00:00:00Z");
        configMap.put("base_url", "https://example.api.gong.io");
        GongSourceParameter parameter = new GongSourceParameter();
        parameter.buildWithConfig(ReadonlyConfig.fromMap(configMap));

        Assertions.assertEquals(3, parameter.getRetry());
        Assertions.assertEquals(100, parameter.getRetryBackoffMultiplierMillis());
        Assertions.assertEquals(10000, parameter.getRetryBackoffMaxMillis());
    }
}
