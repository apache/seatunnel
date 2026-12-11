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

package org.apache.seatunnel.connectors.seatunnel.clevertap.source;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.DeserializationSchema;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.clevertap.source.config.CleverTapSourceParameter;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpClientProvider;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpResponse;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpParameter;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorException;
import org.apache.seatunnel.connectors.seatunnel.http.source.DeserializationCollector;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Queue;

public class CleverTapSourceReaderTest {

    private static final Object LOCK = new Object();

    private static CleverTapSourceParameter parameter() {
        Map<String, Object> options = new HashMap<>();
        options.put("account_id", "ACCOUNT");
        options.put("passcode", "SECRET");
        options.put("event_name", "App Launched");
        options.put("from_date", 20240101);
        options.put("to_date", 20240131);
        options.put("batch_size", 2);
        options.put("base_url", "http://localhost:8099");
        CleverTapSourceParameter parameter = new CleverTapSourceParameter();
        parameter.buildWithConfig(ReadonlyConfig.fromMap(options));
        return parameter;
    }

    private static CleverTapSourceReader reader(
            ScriptedHttpClient client, TestContext context, List<SeaTunnelRow> rows) {
        CleverTapSourceReader reader =
                new CleverTapSourceReader(
                        parameter(),
                        context,
                        new DeserializationCollector(new JsonTextDeserializationSchema()));
        reader.setHttpClient(client);
        reader.setInProgressWaitMs(0);
        return reader;
    }

    private static List<SeaTunnelRow> run(CleverTapSourceReader reader) throws Exception {
        List<SeaTunnelRow> rows = new ArrayList<>();
        reader.pollNext(
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow record) {
                        rows.add(record);
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return LOCK;
                    }
                });
        return rows;
    }

    @Test
    public void testFollowCursorAcrossPages() throws Exception {
        ScriptedHttpClient client = new ScriptedHttpClient();
        client.post(200, "{\"status\":\"success\",\"cursor\":\"c1\"}");
        client.get(
                200,
                "{\"status\":\"success\",\"next_cursor\":\"c2\","
                        + "\"records\":[{\"ts\":20240101120000,\"profile\":{\"objectId\":\"u1\"}},"
                        + "{\"ts\":20240101120001,\"profile\":{\"objectId\":\"u2\"}}]}");
        client.get(
                200,
                "{\"status\":\"success\",\"records\":[{\"ts\":20240102120000,"
                        + "\"event_props\":{\"plan\":\"pro\"}}]}");
        TestContext context = new TestContext();

        List<SeaTunnelRow> rows = run(reader(client, context, null));

        Assertions.assertEquals(3, rows.size());
        JsonNode first = JsonUtils.stringToJsonNode((String) rows.get(0).getField(0));
        Assertions.assertEquals("u1", first.at("/profile/objectId").asText());
        JsonNode last = JsonUtils.stringToJsonNode((String) rows.get(2).getField(0));
        Assertions.assertEquals("pro", last.at("/event_props/plan").asText());
        Assertions.assertTrue(context.noMoreElements);
        Assertions.assertEquals(
                "http://localhost:8099/1/events.json?batch_size=2", client.postUrls.get(0));
        Assertions.assertEquals("ACCOUNT", client.postHeaders.get("X-CleverTap-Account-Id"));
        Assertions.assertTrue(client.postBody.contains("\"event_name\":\"App Launched\""));
        Assertions.assertEquals("c1", client.cursors.get(0));
        Assertions.assertEquals("c2", client.cursors.get(1));
    }

    @Test
    public void testEmptyRangeReturnsNoRows() throws Exception {
        ScriptedHttpClient client = new ScriptedHttpClient();
        client.post(200, "{\"status\":\"success\",\"cursor\":\"c1\"}");
        client.get(200, "{\"status\":\"success\"}");
        TestContext context = new TestContext();

        List<SeaTunnelRow> rows = run(reader(client, context, null));

        Assertions.assertTrue(rows.isEmpty());
        Assertions.assertTrue(context.noMoreElements);
    }

    @Test
    public void testRetryWhileRequestInProgress() throws Exception {
        ScriptedHttpClient client = new ScriptedHttpClient();
        client.post(200, "{\"status\":\"success\",\"cursor\":\"c1\"}");
        client.get(
                202,
                "{\"status\":\"fail\",\"error\":\"Request still in progress, please retry later\","
                        + "\"code\":2}");
        client.get(200, "{\"status\":\"success\",\"records\":[{\"ts\":1}]}");

        List<SeaTunnelRow> rows = run(reader(client, new TestContext(), null));

        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals(2, client.cursors.size());
    }

    @Test
    public void testFailOnErrorResponses() {
        ScriptedHttpClient unauthorized = new ScriptedHttpClient();
        unauthorized.post(
                401, "{\"status\":\"fail\",\"error\":\"Invalid credentials\",\"code\":401}");
        HttpConnectorException e1 =
                Assertions.assertThrows(
                        HttpConnectorException.class,
                        () -> run(reader(unauthorized, new TestContext(), null)));
        Assertions.assertTrue(e1.getMessage().contains("Invalid credentials"));
        Assertions.assertFalse(e1.getMessage().contains("SECRET"));

        ScriptedHttpClient expired = new ScriptedHttpClient();
        expired.post(200, "{\"status\":\"success\",\"cursor\":\"c1\"}");
        expired.get(400, "{\"status\":\"fail\",\"error\":\"Invalid cursor\",\"code\":4004}");
        Assertions.assertThrows(
                HttpConnectorException.class, () -> run(reader(expired, new TestContext(), null)));

        ScriptedHttpClient noCursor = new ScriptedHttpClient();
        noCursor.post(200, "{\"status\":\"success\"}");
        Assertions.assertThrows(
                HttpConnectorException.class, () -> run(reader(noCursor, new TestContext(), null)));

        ScriptedHttpClient stuck = new ScriptedHttpClient();
        stuck.post(200, "{\"status\":\"success\",\"cursor\":\"c1\"}");
        for (int i = 0; i < CleverTapSourceReader.IN_PROGRESS_MAX_ATTEMPTS; i++) {
            stuck.get(202, "{\"status\":\"fail\",\"error\":\"in progress\",\"code\":2}");
        }
        Assertions.assertThrows(
                HttpConnectorException.class, () -> run(reader(stuck, new TestContext(), null)));
    }

    @Test
    public void testNoRequestIsMadeWhileHoldingTheCheckpointLock() throws Exception {
        ScriptedHttpClient client = new ScriptedHttpClient();
        client.post(200, "{\"status\":\"success\",\"cursor\":\"c1\"}");
        client.get(202, "{\"status\":\"fail\",\"error\":\"in progress\",\"code\":2}");
        client.get(200, "{\"status\":\"success\",\"records\":[{\"ts\":1}]}");

        run(reader(client, new TestContext(), null));

        Assertions.assertFalse(client.lockHeldDuringRequest);
    }

    @Test
    public void testCursorIsDecodedBeforeTheHttpClientEscapesIt() throws Exception {
        ScriptedHttpClient client = new ScriptedHttpClient();
        client.post(200, "{\"status\":\"success\",\"cursor\":\"ZyZj%2FAbc\"}");
        client.get(200, "{\"status\":\"success\",\"next_cursor\":\"x/y+z=\",\"records\":[]}");
        client.get(200, "{\"status\":\"success\"}");

        run(reader(client, new TestContext(), null));

        Assertions.assertEquals("ZyZj/Abc", client.cursors.get(0));
        Assertions.assertEquals("x/y+z=", client.cursors.get(1));
    }

    @Test
    public void testPercentDecode() {
        Assertions.assertEquals("ab/cd", CleverTapSourceReader.percentDecode("ab%2Fcd"));
        Assertions.assertEquals("a+b+", CleverTapSourceReader.percentDecode("a+b%2B"));
        Assertions.assertEquals("100%", CleverTapSourceReader.percentDecode("100%"));
        Assertions.assertEquals("%zz", CleverTapSourceReader.percentDecode("%zz"));
        Assertions.assertEquals("%2", CleverTapSourceReader.percentDecode("%2"));
        Assertions.assertEquals("\u20ac", CleverTapSourceReader.percentDecode("%E2%82%AC"));
        Assertions.assertEquals("plain", CleverTapSourceReader.percentDecode("plain"));
    }

    @Test
    public void testBatchEndDateInTheFutureIsClampedAndStartDateInTheFutureFails()
            throws Exception {
        ScriptedHttpClient clamp = new ScriptedHttpClient();
        clamp.post(200, "{\"status\":\"success\",\"cursor\":\"c1\"}");
        clamp.get(200, "{\"status\":\"success\"}");
        CleverTapSourceReader reader = reader(clamp, new TestContext(), null);
        reader.setClock(Clock.fixed(Instant.parse("2024-01-20T10:00:00Z"), ZoneOffset.UTC));
        run(reader);
        // the job asks for 20240101..20240131, but CleverTap rejects future dates
        Assertions.assertTrue(clamp.postBody.contains("\"to\":20240120"));

        ScriptedHttpClient future = new ScriptedHttpClient();
        CleverTapSourceReader tooEarly = reader(future, new TestContext(), null);
        tooEarly.setClock(Clock.fixed(Instant.parse("2023-12-31T10:00:00Z"), ZoneOffset.UTC));
        Assertions.assertThrows(IllegalArgumentException.class, () -> run(tooEarly));
    }

    private static final class JsonTextDeserializationSchema
            implements DeserializationSchema<SeaTunnelRow> {

        private final SeaTunnelRowType producedType =
                new SeaTunnelRowType(
                        new String[] {"json"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});

        @Override
        public SeaTunnelRow deserialize(byte[] message) throws IOException {
            return new SeaTunnelRow(new Object[] {new String(message, StandardCharsets.UTF_8)});
        }

        @Override
        public SeaTunnelDataType<SeaTunnelRow> getProducedType() {
            return producedType;
        }
    }

    private static final class ScriptedHttpClient extends HttpClientProvider {

        private final Queue<HttpResponse> postResponses = new LinkedList<>();
        private final Queue<HttpResponse> getResponses = new LinkedList<>();
        private final List<String> postUrls = new ArrayList<>();
        private final List<String> cursors = new ArrayList<>();
        private Map<String, String> postHeaders;
        private String postBody;

        private boolean lockHeldDuringRequest;

        private ScriptedHttpClient() {
            super(new HttpParameter());
        }

        private void post(int code, String body) {
            postResponses.add(new HttpResponse(code, body));
        }

        private void get(int code, String body) {
            getResponses.add(new HttpResponse(code, body));
        }

        @Override
        public HttpResponse doPost(String url, Map<String, String> headers, String body) {
            lockHeldDuringRequest |= Thread.holdsLock(LOCK);
            postUrls.add(url);
            postHeaders = headers;
            postBody = body;
            return postResponses.remove();
        }

        @Override
        public HttpResponse doGet(
                String url, Map<String, String> headers, Map<String, String> params) {
            lockHeldDuringRequest |= Thread.holdsLock(LOCK);
            cursors.add(params.get("cursor"));
            return getResponses.remove();
        }
    }

    private static final class TestContext extends SingleSplitReaderContext {

        private boolean noMoreElements;

        private TestContext() {
            super(null);
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.BOUNDED;
        }

        @Override
        public void signalNoMoreElement() {
            noMoreElements = true;
        }
    }
}
