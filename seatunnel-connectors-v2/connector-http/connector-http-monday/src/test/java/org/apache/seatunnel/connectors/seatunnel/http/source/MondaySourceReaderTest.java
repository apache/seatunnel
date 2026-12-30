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

package org.apache.seatunnel.connectors.seatunnel.http.source;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.factory.FactoryUtil;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpClientProvider;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpResponse;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorException;
import org.apache.seatunnel.connectors.seatunnel.monday.MondaySource;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.WriterAppender;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;

import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.QueueDispatcher;
import okhttp3.mockwebserver.RecordedRequest;

import java.io.StringWriter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Exercises the registered source with real HTTP, without exposing a configurable API host. */
class MondaySourceReaderTest {
    private final MockWebServer server = new MockWebServer();
    private final SingleSplitReaderContext context = Mockito.mock(SingleSplitReaderContext.class);
    private final List<SeaTunnelRow> rows = new ArrayList<>();
    private final Collector<SeaTunnelRow> output =
            new Collector<SeaTunnelRow>() {
                @Override
                public void collect(SeaTunnelRow row) {
                    Assertions.assertTrue(Thread.holdsLock(getCheckpointLock()));
                    rows.add(row);
                }

                @Override
                public Object getCheckpointLock() {
                    return this;
                }
            };
    private MondaySource source;

    @BeforeEach
    void start() throws Exception {
        ((QueueDispatcher) server.getDispatcher())
                .setFailFast(new MockResponse().setResponseCode(400));
        server.start();
        Mockito.when(context.getBoundedness()).thenReturn(Boundedness.BOUNDED);
        source = createSource(2);
    }

    private MondaySource createSource(int pageSize) {
        ClassLoader loader = getClass().getClassLoader();
        TableSourceFactory factory =
                FactoryUtil.discoverFactory(loader, TableSourceFactory.class, "Monday");
        Assertions.assertEquals(MondaySource.class, factory.getSourceClass());
        Map<String, Object> options = new HashMap<>();
        options.put("board_id", "42");
        options.put("token", "dummy-token");
        options.put("page_size", pageSize);
        return MondaySource.class.cast(
                factory.createSource(
                                new TableSourceFactoryContext(
                                        ReadonlyConfig.fromMap(options), loader))
                        .createSource());
    }

    @AfterEach
    void stop() throws Exception {
        server.shutdown();
    }

    private void read() throws Exception {
        readInto(output);
    }

    private void readInto(Collector<SeaTunnelRow> destination) throws Exception {
        try (HttpSourceReader reader = newReader()) {
            reader.open();
            reader.pollNext(destination);
            Assertions.assertNull(reader.snapshotState(1L).get(0).getState());
        }
    }

    private HttpSourceReader newReader() {
        HttpSourceReader reader = source.createReader(context);
        Assertions.assertEquals("https://api.monday.com/v2", reader.httpParameter.getUrl());
        Assertions.assertFalse(reader.httpParameter.toString().contains("dummy-token"));
        reader.httpParameter.setUrl(server.url("/v2").toString());
        return reader;
    }

    private ObjectNode page(String cursor, String... ids) {
        return page(false, cursor, ids);
    }

    private ObjectNode nextPage(String cursor, String... ids) {
        return page(true, cursor, ids);
    }

    private ObjectNode page(boolean next, String cursor, String... ids) {
        ObjectNode response = JsonUtils.createObjectNode();
        ObjectNode data = response.putObject("data");
        ObjectNode page =
                next
                        ? data.putObject("next_items_page")
                        : data.putArray("boards")
                                .addObject()
                                .put("id", "42")
                                .putObject("items_page");
        page.put("cursor", cursor);
        page.putArray("items");
        for (String id : ids) {
            page.withArray("items")
                    .addObject()
                    .put("id", id)
                    .put("name", "任务 " + id)
                    .putNull("updated_at")
                    .putArray("column_values");
        }
        return response;
    }

    private void enqueue(ObjectNode response) {
        server.enqueue(new MockResponse().setBody(response.toString()));
    }

    private JsonNode request() throws Exception {
        return request(2);
    }

    private JsonNode request(int expectedLimit) throws Exception {
        RecordedRequest request = server.takeRequest(3, TimeUnit.SECONDS);
        Assertions.assertNotNull(request);
        Assertions.assertEquals("POST", request.getMethod());
        Assertions.assertEquals("/v2", request.getPath());
        Assertions.assertEquals("dummy-token", request.getHeader("Authorization"));
        Assertions.assertEquals("2026-10", request.getHeader("API-Version"));
        Assertions.assertTrue(request.getHeader("Content-Type").startsWith("application/json"));
        String body = request.getBody().readUtf8();
        Assertions.assertFalse(body.contains("dummy-token"));
        JsonNode envelope = JsonUtils.stringToJsonNode(body);
        String query = envelope.get("query").textValue();
        Assertions.assertTrue(
                query.contains(
                        "cursor items { id name updated_at column_values { id text value } }"));
        JsonNode variables = envelope.get("variables");
        Assertions.assertEquals(expectedLimit, variables.get("limit").intValue());
        Assertions.assertEquals(2, variables.size());
        if (variables.has("board")) {
            Assertions.assertEquals("42", variables.get("board").textValue());
            Assertions.assertTrue(
                    query.contains("boards(ids: [$board]) { id items_page(limit: $limit)"));
            Assertions.assertFalse(query.contains("$cursor"));
            Assertions.assertFalse(variables.has("cursor"));
        } else {
            Assertions.assertTrue(
                    query.contains("next_items_page(limit: $limit, cursor: $cursor)"));
            Assertions.assertFalse(query.contains("$board"));
            Assertions.assertTrue(variables.path("cursor").isTextual());
        }
        return variables.path("cursor");
    }

    @Test
    void pagingAndRestart() throws Exception {
        String cursor = "opaque+/=%2B";
        ObjectNode first = page(cursor, "9999999999999999", "2");
        ObjectNode item = (ObjectNode) first.at("/data/boards/0/items_page/items/0");
        item.put("updated_at", "2026-05-01T01:23:45Z");
        item.withArray("column_values")
                .addObject()
                .put("id", "status")
                .putNull("text")
                .putObject("value")
                .put("index", 2);
        enqueue(first);
        enqueue(nextPage(null, "3"));
        read();
        Assertions.assertEquals(2, server.getRequestCount());
        Assertions.assertTrue(request().isMissingNode());
        Assertions.assertEquals(cursor, request().textValue());
        Assertions.assertEquals(3, rows.size());
        Assertions.assertArrayEquals(
                new Object[] {
                    "42",
                    "9999999999999999",
                    "任务 9999999999999999",
                    "2026-05-01T01:23:45Z",
                    item.get("column_values").toString()
                },
                rows.get(0).getFields());
        Assertions.assertArrayEquals(
                new Object[] {"42", "2", "任务 2", null, "[]"}, rows.get(1).getFields());
        Assertions.assertEquals("3", rows.get(2).getField(1));
        Mockito.verify(context).signalNoMoreElement();
        enqueue(page(null, "1", "2"));
        read();
        Assertions.assertTrue(request().isMissingNode());
        Assertions.assertEquals(5, rows.size());
        String tableId = source.getProducedCatalogTables().get(0).getTablePath().toString();
        rows.forEach(row -> Assertions.assertEquals(tableId, row.getTableId()));
    }

    @Test
    void emptyBoard() throws Exception {
        enqueue(page(null));
        read();
        Assertions.assertTrue(rows.isEmpty());
        Mockito.verify(context).signalNoMoreElement();
    }

    @Test
    void fullPageAndEmptyIntermediatePageFollowCursor() throws Exception {
        source = createSource(500);
        String[] ids = new String[500];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = String.valueOf(i + 1);
        }
        enqueue(page("next+/==", ids));
        enqueue(nextPage("last"));
        enqueue(nextPage(null, "501"));
        read();
        Assertions.assertEquals(3, server.getRequestCount());
        Assertions.assertTrue(request(500).isMissingNode());
        Assertions.assertEquals("next+/==", request(500).textValue());
        Assertions.assertEquals("last", request(500).textValue());
        Assertions.assertEquals(501, rows.size());
        for (int i = 0; i < rows.size(); i++) {
            Assertions.assertEquals(String.valueOf(i + 1), rows.get(i).getField(1));
        }
        Mockito.verify(context).signalNoMoreElement();
    }

    @Test
    void expiredCursorFailsAndNewReaderRestartsFromFirstPage() throws Exception {
        enqueue(page("expired", "1"));
        ObjectNode failure = JsonUtils.createObjectNode();
        failure.putNull("data").putArray("errors").addObject().put("message", "Cursor expired");
        enqueue(failure);
        Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertEquals(1, rows.size());
        Assertions.assertTrue(request().isMissingNode());
        Assertions.assertEquals("expired", request().textValue());
        Mockito.verify(context, Mockito.never()).signalNoMoreElement();

        enqueue(page("fresh", "1"));
        enqueue(nextPage(null, "2"));
        read();
        Assertions.assertTrue(request().isMissingNode());
        Assertions.assertEquals("fresh", request().textValue());
        Assertions.assertEquals(3, rows.size());
        Assertions.assertEquals("1", rows.get(0).getField(1));
        Assertions.assertEquals("1", rows.get(1).getField(1));
        Assertions.assertEquals("2", rows.get(2).getField(1));
        Mockito.verify(context).signalNoMoreElement();
    }

    @Test
    void rejectsWrongResponseShapeOnEitherPage() throws Exception {
        enqueue(nextPage(null, "1"));
        Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertTrue(rows.isEmpty());

        enqueue(page("next", "1"));
        enqueue(page(null, "2"));
        Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertEquals(1, rows.size());
        Mockito.verify(context, Mockito.never()).signalNoMoreElement();
    }

    @Test
    void partialErrorsDoNotPublish() throws Exception {
        enqueue(page("a", "1"));
        ObjectNode bad = nextPage(null, "2");
        bad.putArray("errors").addObject().put("message", "dummy-token");
        enqueue(bad);
        HttpConnectorException error =
                Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertFalse(error.getMessage().contains("dummy-token"));
        Assertions.assertEquals(1, rows.size());
        Mockito.verify(context, Mockito.never()).signalNoMoreElement();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void pageLimitRequiresATerminalCursor(boolean terminal) throws Exception {
        try (HttpSourceReader reader = newReader()) {
            AtomicInteger requests = new AtomicInteger();
            mockRequest(
                    reader,
                    invocation -> {
                        int n = requests.incrementAndGet();
                        if (n == 10000) {
                            return new HttpResponse(
                                    200, nextPage(terminal ? null : "more", "last").toString());
                        }
                        Assertions.assertTrue(n < 10000);
                        return new HttpResponse(200, page(n > 1, String.valueOf(n)).toString());
                    });
            if (terminal) {
                reader.pollNext(output);
                Assertions.assertEquals(1, rows.size());
                Mockito.verify(context).signalNoMoreElement();
            } else {
                HttpConnectorException error =
                        Assertions.assertThrows(
                                HttpConnectorException.class, () -> reader.pollNext(output));
                Assertions.assertTrue(error.getMessage().contains("10000"));
                Assertions.assertTrue(rows.isEmpty());
                Mockito.verify(context, Mockito.never()).signalNoMoreElement();
            }
            Assertions.assertEquals(10000, requests.get());
        }
    }

    @Test
    void cyclicCursorFailsBeforeRowsArePublished() {
        enqueue(page("a", "1"));
        enqueue(nextPage("b"));
        enqueue(nextPage("a", "2"));
        Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals(3, server.getRequestCount());
    }

    @Test
    void retriesKeepTheSameCursor() throws Exception {
        enqueue(page("a", "1"));
        server.enqueue(new MockResponse().setResponseCode(429));
        server.enqueue(new MockResponse().setResponseCode(503));
        enqueue(nextPage(null, "2"));
        read();
        Assertions.assertEquals(2, rows.size());
        Assertions.assertTrue(request().isMissingNode());
        for (int i = 0; i < 3; i++) {
            Assertions.assertEquals("a", request().textValue());
        }
    }

    @Test
    void retriesTransientServerErrorsAcrossPages() throws Exception {
        server.enqueue(new MockResponse().setResponseCode(500));
        enqueue(page("a", "1"));
        server.enqueue(new MockResponse().setResponseCode(502));
        server.enqueue(new MockResponse().setResponseCode(504));
        enqueue(nextPage(null, "2"));
        read();
        Assertions.assertEquals(5, server.getRequestCount());
        Assertions.assertTrue(request().isMissingNode());
        Assertions.assertTrue(request().isMissingNode());
        for (int i = 0; i < 3; i++) {
            Assertions.assertEquals("a", request().textValue());
        }
        Assertions.assertEquals(2, rows.size());
        Assertions.assertEquals("1", rows.get(0).getField(1));
        Assertions.assertEquals("2", rows.get(1).getField(1));
    }

    @Test
    void unauthorizedIsNotRetried() {
        server.enqueue(new MockResponse().setResponseCode(401).setBody("dummy-token"));
        HttpConnectorException error =
                Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertFalse(error.getMessage().contains("dummy-token"));
        Assertions.assertEquals(1, server.getRequestCount());
    }

    @Test
    void retryBudgetIsBounded() {
        for (int i = 0; i < 4; i++) {
            server.enqueue(new MockResponse().setResponseCode(429).setBody("dummy-token"));
        }
        HttpConnectorException error =
                Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertTrue(error.getMessage().contains("429"));
        Assertions.assertFalse(error.getMessage().contains("dummy-token"));
        Assertions.assertEquals(4, server.getRequestCount());
        Assertions.assertTrue(rows.isEmpty());
    }

    @Test
    void missingOrWrongBoardFails() {
        ObjectNode missing = JsonUtils.createObjectNode();
        missing.putObject("data").putArray("boards");
        enqueue(missing);
        Assertions.assertThrows(HttpConnectorException.class, this::read);
        ObjectNode wrong = page(null, "1");
        ((ObjectNode) wrong.at("/data/boards/0")).put("id", "43");
        enqueue(wrong);
        Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertTrue(rows.isEmpty());
    }

    @Test
    void malformedAndIncompletePagesFail() {
        server.enqueue(new MockResponse().setBody("{dummy-token"));
        HttpConnectorException error =
                Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertFalse(error.getMessage().contains("dummy-token"));
        for (String key : new String[] {"cursor", "items"}) {
            ObjectNode broken = page(null, "1");
            ((ObjectNode) broken.at("/data/boards/0/items_page")).remove(key);
            enqueue(broken);
            Assertions.assertThrows(HttpConnectorException.class, this::read);
        }
        Assertions.assertTrue(rows.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {" ", "\u3000", "\u00A0", "\u2003\u202F "})
    void blankCursorRejectsWholePage(String blank) {
        enqueue(page(blank, "1", "2"));
        Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertEquals(1, server.getRequestCount());
        Assertions.assertTrue(rows.isEmpty());
    }

    @Test
    void invalidColumnOnNextPagePreservesOnlyPreviousRows() {
        enqueue(page("next", "1"));
        ObjectNode next = nextPage(null, "2", "3");
        ((ObjectNode) next.at("/data/next_items_page/items/1"))
                .withArray("column_values")
                .addObject()
                .put("id", "status")
                .putNull("text");
        enqueue(next);

        Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals("1", rows.get(0).getField(1));
        Mockito.verify(context, Mockito.never()).signalNoMoreElement();
    }

    @Test
    void invalidLastItemRejectsWholePage() {
        ObjectNode broken = page(null, "1", "2");
        ((ObjectNode) broken.at("/data/boards/0/items_page/items/1")).remove("name");
        enqueue(broken);
        Assertions.assertThrows(HttpConnectorException.class, this::read);
        ObjectNode invalid = page(null, "1", "2");
        ((ObjectNode) invalid.at("/data/boards/0/items_page/items/1"))
                .withArray("column_values")
                .addNull();
        enqueue(invalid);
        Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertTrue(rows.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"  ", "\u00A0", "\u2003\u2007 "})
    void blankItemIdRejectsWholePage(String blank) {
        enqueue(page(null, "1", blank));
        Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertTrue(rows.isEmpty());
        Mockito.verify(context, Mockito.never()).signalNoMoreElement();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "\u00A0", "\u2003\u2007 "})
    void blankColumnIdRejectsWholePage(String blank) {
        ObjectNode response = page(null, "1", "2");
        ((ObjectNode) response.at("/data/boards/0/items_page/items/1"))
                .withArray("column_values")
                .addObject()
                .put("id", blank)
                .putNull("text")
                .putNull("value");
        enqueue(response);
        Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertTrue(rows.isEmpty());
    }

    @Test
    void collectionFailureDoesNotAdvanceOrRetry() {
        enqueue(page("second", "1"));
        Collector<SeaTunnelRow> failed = Mockito.mock(Collector.class);
        Mockito.when(failed.getCheckpointLock()).thenReturn(this);
        IllegalStateException sinkFailure = new IllegalStateException("sink stopped");
        Mockito.doThrow(sinkFailure).when(failed).collect(Mockito.any(SeaTunnelRow.class));
        Assertions.assertSame(
                sinkFailure,
                Assertions.assertThrows(IllegalStateException.class, () -> readInto(failed)));
        Mockito.verify(failed).collect(Mockito.any(SeaTunnelRow.class));
        Assertions.assertEquals(1, server.getRequestCount());
        Mockito.verify(context, Mockito.never()).signalNoMoreElement();
    }

    @Test
    void finishedReaderDoesNotReadTheBoardAgain() throws Exception {
        enqueue(page(null, "1"));
        enqueue(page(null, "2"));
        try (HttpSourceReader reader = newReader()) {
            reader.open();
            reader.pollNext(output);
            reader.pollNext(output);
        }
        Assertions.assertEquals(1, server.getRequestCount());
        Assertions.assertEquals(1, rows.size());
        Mockito.verify(context).signalNoMoreElement();
    }

    @Test
    void rejectsTrailingResponseBeforePublishing() {
        server.enqueue(new MockResponse().setBody(page(null, "1") + " {\"errors\":[{}]}"));
        Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertTrue(rows.isEmpty());
    }

    @Test
    void rejectsAmbiguousCursorBeforePublishing() {
        String duplicate =
                page(null, "1")
                        .toString()
                        .replace("\"cursor\":null", "\"cursor\":\"next\",\"cursor\":null");
        server.enqueue(new MockResponse().setBody(duplicate));
        Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertTrue(rows.isEmpty());
    }

    @Test
    void preservesColumnValuesAndEscapedNames() throws Exception {
        ObjectNode first = page(null, "1");
        ObjectNode item = (ObjectNode) first.at("/data/boards/0/items_page/items/0");
        String name = "任务 \"one\"\n\\two";
        item.put("name", name);
        String columns =
                "[{\"id\":\"status\",\"text\":\"已完成\",\"value\":\"{\\\"index\\\":1}\"},"
                        + "{\"id\":\"empty\",\"text\":null,\"value\":null},"
                        + "{\"id\":\"number\",\"text\":null,\"value\":1.234567890123456789}]";
        server.enqueue(
                new MockResponse()
                        .setBody(
                                first.toString()
                                        .replace(
                                                "\"column_values\":[]",
                                                "\"column_values\":" + columns)));
        read();
        Assertions.assertEquals(name, rows.get(0).getField(2));
        Assertions.assertEquals(columns, rows.get(0).getField(4));
    }

    @Test
    void excessiveDelayDoesNotRetryImmediately() {
        server.enqueue(
                new MockResponse()
                        .setResponseCode(429)
                        .setBody("{\"errors\":[{\"extensions\":{\"retry_in_seconds\":3600}}]}"));
        enqueue(page(null, "1"));
        Assertions.assertThrows(HttpConnectorException.class, this::read);
        Assertions.assertEquals(1, server.getRequestCount());
        Assertions.assertTrue(rows.isEmpty());
    }

    private static void mockRequest(HttpSourceReader reader, Answer<HttpResponse> response)
            throws Exception {
        reader.httpClient = Mockito.mock(HttpClientProvider.class);
        Mockito.when(
                        reader.httpClient.execute(
                                Mockito.anyString(),
                                Mockito.anyString(),
                                Mockito.anyMap(),
                                Mockito.isNull(),
                                Mockito.anyString(),
                                Mockito.anyBoolean()))
                .thenAnswer(response);
    }

    @Test
    void requestsAndRetriesRunOutsideCheckpointLock() throws Exception {
        try (HttpSourceReader reader = newReader()) {
            List<Boolean> locks = new ArrayList<>();
            mockRequest(
                    reader,
                    invocation -> {
                        locks.add(Thread.holdsLock(output.getCheckpointLock()));
                        if (locks.size() == 1) {
                            return new HttpResponse(200, page("next", "1").toString());
                        }
                        if (locks.size() == 2) {
                            return new HttpResponse(429);
                        }
                        return new HttpResponse(200, nextPage(null, "2").toString());
                    });
            reader.pollNext(output);
            Assertions.assertEquals(Arrays.asList(false, false, false), locks);
            Assertions.assertEquals(2, rows.size());
            Mockito.verify(context).signalNoMoreElement();
        }
    }

    @Test
    void debugLogOmitsItemsCursorAndGraphqlErrors() throws Exception {
        Logger logger = (Logger) LogManager.getLogger(HttpSourceReader.class);
        Level previous = logger.getLevel();
        StringWriter messages = new StringWriter();
        WriterAppender capture =
                WriterAppender.newBuilder().setName("MondayReaderTest").setTarget(messages).build();
        capture.start();
        logger.addAppender(capture);
        try {
            logger.setLevel(Level.DEBUG);
            enqueue(page("private-cursor", "private-item"));
            enqueue(nextPage(null, "2"));
            read();
            Assertions.assertEquals(2, rows.size());
            ObjectNode limited = page(null, "private-item");
            limited.putArray("errors")
                    .addObject()
                    .put("message", "private-limit-error")
                    .putObject("extensions")
                    .put("code", "RATE_LIMIT_EXCEEDED")
                    .put("retry_in_seconds", 1);
            enqueue(limited);
            HttpConnectorException error =
                    Assertions.assertThrows(HttpConnectorException.class, this::read);
            Assertions.assertEquals(3, server.getRequestCount());
            Assertions.assertEquals(2, rows.size());
            Assertions.assertFalse(error.getMessage().contains("private-limit-error"));
            Assertions.assertFalse(messages.toString().contains("private-limit-error"));
            Assertions.assertFalse(messages.toString().contains("dummy-token"));
            Assertions.assertFalse(messages.toString().contains("private-item"));
            Assertions.assertFalse(messages.toString().contains("private-cursor"));
        } finally {
            logger.setLevel(previous);
            logger.removeAppender(capture);
            capture.stop();
        }
    }

    @Test
    void interruptedBackoffDoesNotReportRetryExhaustion() throws Exception {
        try (HttpSourceReader reader = newReader()) {
            mockRequest(
                    reader,
                    invocation -> {
                        Thread.currentThread().interrupt();
                        return new HttpResponse(429);
                    });
            try {
                Assertions.assertThrows(InterruptedException.class, reader::executeRequest);
                Assertions.assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }
    }
}
