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
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.gong.config.GongSourceParameter;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpRequestMethod;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;

import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public class GongSourceFactoryTest {

    private Map<String, Object> baseConfig() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("access_key", "test-key");
        configMap.put("access_key_secret", "test-secret");
        configMap.put("from_date_time", "2026-12-01T00:00:00Z");
        configMap.put("to_date_time", "2026-12-08T00:00:00Z");
        configMap.put("base_url", "https://example.api.gong.io");
        return configMap;
    }

    @Test
    public void testMissingBaseUrlRejected() {
        Map<String, Object> configMap = baseConfig();
        configMap.remove("base_url");
        GongSourceParameter parameter = new GongSourceParameter();
        IllegalArgumentException exception =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () -> parameter.buildWithConfig(ReadonlyConfig.fromMap(configMap)));
        Assertions.assertTrue(exception.getMessage().contains("base_url"));
    }

    @Test
    public void testNonHttpsBaseUrlRejected() {
        Map<String, Object> configMap = baseConfig();
        configMap.put("base_url", "http://example.api.gong.io");
        GongSourceParameter parameter = new GongSourceParameter();
        IllegalArgumentException exception =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () -> parameter.buildWithConfig(ReadonlyConfig.fromMap(configMap)));
        Assertions.assertTrue(exception.getMessage().contains("HTTPS"));
    }

    @Test
    public void testFactoryIdentifier() {
        Assertions.assertEquals("Gong", new GongSourceFactory().factoryIdentifier());
    }

    @Test
    public void testParameterBuildingAndBasicAuthHeader() {
        Map<String, Object> configMap = baseConfig();
        configMap.put("workspace_id", "ws-1");
        GongSourceParameter parameter = new GongSourceParameter();
        parameter.buildWithConfig(ReadonlyConfig.fromMap(configMap));

        String expected =
                "Basic "
                        + Base64.getEncoder()
                                .encodeToString(
                                        "test-key:test-secret".getBytes(StandardCharsets.UTF_8));
        Assertions.assertEquals(expected, parameter.getHeaders().get("Authorization"));
        Assertions.assertEquals(HttpRequestMethod.GET, parameter.getMethod());
        Assertions.assertEquals("https://example.api.gong.io/v2/calls", parameter.getUrl());
        Assertions.assertEquals("2026-12-01T00:00:00Z", parameter.getParams().get("fromDateTime"));
        Assertions.assertEquals("2026-12-08T00:00:00Z", parameter.getParams().get("toDateTime"));
        Assertions.assertEquals("ws-1", parameter.getParams().get("workspaceId"));
        Assertions.assertFalse(parameter.toString().contains("test-secret"));
    }

    @Test
    public void testBlankSecretAndInvalidWindowValidation() {
        Map<String, Object> blank = baseConfig();
        blank.put("access_key_secret", "   ");
        GongSourceParameter parameter = new GongSourceParameter();
        Exception ex =
                Assertions.assertThrows(
                        Exception.class,
                        () -> parameter.buildWithConfig(ReadonlyConfig.fromMap(blank)));
        Assertions.assertTrue(ex.getMessage().contains("access_key_secret"));

        Map<String, Object> reversed = baseConfig();
        reversed.put("from_date_time", "2026-12-08T00:00:00Z");
        reversed.put("to_date_time", "2026-12-01T00:00:00Z");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> parameter.buildWithConfig(ReadonlyConfig.fromMap(reversed)));

        Map<String, Object> badDate = baseConfig();
        badDate.put("from_date_time", "not-a-date");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> parameter.buildWithConfig(ReadonlyConfig.fromMap(badDate)));
    }

    @Test
    public void testSourceReaderPaginationAndNullFields() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            String page1 =
                    "{\"records\":{\"totalRecords\":2,\"currentPageSize\":1,"
                            + "\"currentPageNumber\":1,\"cursor\":\"abc123\"},"
                            + "\"calls\":[{\"id\":\"111\",\"title\":\"Call 1\","
                            + "\"scheduled\":\"2026-12-01T10:00:00Z\","
                            + "\"started\":\"2026-12-01T10:01:00Z\",\"duration\":600,"
                            + "\"primaryUserId\":\"u1\",\"direction\":\"Outbound\","
                            + "\"isPrivate\":false}]}";
            String page2 =
                    "{\"records\":{\"totalRecords\":2,\"currentPageSize\":1,"
                            + "\"currentPageNumber\":2},"
                            + "\"calls\":[{\"id\":\"222\",\"title\":null}]}";
            server.enqueue(new MockResponse().setBody(page1).setResponseCode(200));
            server.enqueue(new MockResponse().setBody(page2).setResponseCode(200));
            server.start();

            Map<String, Object> configMap = baseConfig();
            configMap.put("base_url", server.url("/").toString());
            GongSource source = new GongSource(ReadonlyConfig.fromMap(configMap));
            Assertions.assertEquals(
                    19,
                    source.getProducedCatalogTables().get(0).getTableSchema().getColumns().size());

            SourceReader.Context ctx = Mockito.mock(SourceReader.Context.class);
            GongSourceReader reader =
                    (GongSourceReader) source.createReader(new SingleSplitReaderContext(ctx));
            List<SeaTunnelRow> rows = new ArrayList<>();
            Collector<SeaTunnelRow> collector =
                    new Collector<SeaTunnelRow>() {
                        @Override
                        public void collect(SeaTunnelRow record) {
                            rows.add(record);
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

            RecordedRequest first = server.takeRequest(5, TimeUnit.SECONDS);
            Assertions.assertNotNull(first);
            Assertions.assertTrue(first.getPath().startsWith("/v2/calls?"));
            Assertions.assertNull(first.getRequestUrl().queryParameter("cursor"));
            Assertions.assertEquals(
                    "2026-12-01T00:00:00Z", first.getRequestUrl().queryParameter("fromDateTime"));
            RecordedRequest second = server.takeRequest(5, TimeUnit.SECONDS);
            Assertions.assertNotNull(second);
            Assertions.assertEquals("abc123", second.getRequestUrl().queryParameter("cursor"));
            Assertions.assertEquals(2, server.getRequestCount());

            Assertions.assertEquals(2, rows.size());
            Assertions.assertEquals("111", rows.get(0).getField(0));
            Assertions.assertEquals("Call 1", rows.get(0).getField(2));
            Assertions.assertEquals(600L, rows.get(0).getField(5));
            Assertions.assertEquals(
                    OffsetDateTime.parse("2026-12-01T10:00:00Z"), rows.get(0).getField(3));
            Assertions.assertEquals(false, rows.get(0).getField(18));
            Assertions.assertEquals("222", rows.get(1).getField(0));
            Assertions.assertNull(rows.get(1).getField(2));
        }
    }

    @Test
    public void testEmptyResult() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(
                    new MockResponse()
                            .setBody("{\"records\":{\"totalRecords\":0},\"calls\":[]}")
                            .setResponseCode(200));
            server.start();
            Map<String, Object> configMap = baseConfig();
            configMap.put("base_url", server.url("/").toString());
            GongSource source = new GongSource(ReadonlyConfig.fromMap(configMap));
            SourceReader.Context ctx = Mockito.mock(SourceReader.Context.class);
            GongSourceReader reader =
                    (GongSourceReader) source.createReader(new SingleSplitReaderContext(ctx));
            List<SeaTunnelRow> rows = new ArrayList<>();
            Collector<SeaTunnelRow> collector =
                    new Collector<SeaTunnelRow>() {
                        @Override
                        public void collect(SeaTunnelRow record) {
                            rows.add(record);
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
            Assertions.assertEquals(0, rows.size());
            Assertions.assertEquals(1, server.getRequestCount());
        }
    }
}
