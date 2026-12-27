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
package org.apache.seatunnel.connectors.seatunnel.http;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.http.source.HttpSource;
import org.apache.seatunnel.connectors.seatunnel.http.source.HttpSourceReader;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.sun.net.httpserver.HttpServer;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Exercises response-level termination and row publication using bounded loopback requests. Empty
 * pages finish, full multiline pages continue, and malformed records remain failures.
 */
@Timeout(15)
class HttpMultilinePaginationTest {
    private HttpServer server;
    private final Map<String, Object> config = new HashMap<>();
    private final Map<String, Object> paging = new HashMap<>();
    private final List<SeaTunnelRow> rows = new ArrayList<>();
    private final List<String> responses = new ArrayList<>();
    private final List<String> queries = new ArrayList<>();
    private final AtomicInteger requests = new AtomicInteger();
    private SingleSplitReaderContext context;

    @BeforeEach
    void startServer() throws Exception {
        context = mock(SingleSplitReaderContext.class);
        when(context.getBoundedness()).thenReturn(Boundedness.BOUNDED);
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/data",
                exchange -> {
                    try {
                        int index = requests.getAndIncrement();
                        queries.add(exchange.getRequestURI().getRawQuery());
                        if (index >= responses.size()) {
                            exchange.sendResponseHeaders(500, -1);
                            return;
                        }
                        byte[] data = responses.get(index).getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(200, data.length == 0 ? -1 : data.length);
                        if (data.length > 0) {
                            exchange.getResponseBody().write(data);
                        }
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        config.put("url", "http://127.0.0.1:" + server.getAddress().getPort() + "/data");
        config.put("connect_timeout_ms", 1000);
        config.put("socket_timeout_ms", 1000);
        config.put("format", "json");
        config.put(
                "schema",
                Collections.singletonMap("fields", Collections.singletonMap("id", "int")));
        config.put("enable_multi_lines", true);
        config.put("keep_page_param_as_http_param", true);
        paging.put("page_type", "PageNumber");
        paging.put("page_field", "page");
        paging.put("batch_size", 2);
        paging.put("total_page_size", 0L);
        config.put("pageing", paging);
    }

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"\n", "\r\n", "\n \t\n"})
    void fullPageContinuesAndShortPageStops(String separator) throws Exception {
        responses.add("{\"id\":1}" + separator + "{\"id\":2}" + separator);
        responses.add("{\"id\":3}");
        read();
        assertIds(1, 2, 3);
        assertEquals(Arrays.asList("page=1", "page=2"), queries);
    }

    @Test
    void objectFieldCountDoesNotMakeAShortPageLookFull() throws Exception {
        responses.add("{\"id\":1,\"extra\":\"value\"}\n");
        read();
        assertIds(1);
        assertEquals(1, requests.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "\n", " \t\r\n\n"})
    void emptyPageStopsAfterAFullPage(String emptyPage) throws Exception {
        responses.add("{\"id\":1}\n{\"id\":2}\n");
        responses.add(emptyPage);
        read();
        assertIds(1, 2);
        assertEquals(2, requests.get());
    }

    @Test
    void explicitTotalContinuesThroughShortAndEmptyPages() throws Exception {
        paging.put("total_page_size", 3L);
        responses.add("{\"id\":1}\n");
        responses.add("\n \t\n");
        responses.add("{\"id\":2}\n");
        read();
        assertIds(1, 2);
        assertEquals(Arrays.asList("page=1", "page=2", "page=3"), queries);
    }

    @Test
    void contentFieldCountsRecordsAcrossLines() throws Exception {
        config.put("content_field", "$.data");
        responses.add("{\"data\":{\"id\":1}}\n{\"data\":{\"id\":2}}\n");
        responses.add("{\"data\":{\"id\":3}}\n");
        read();
        assertIds(1, 2, 3);
        assertEquals(2, requests.get());
    }

    @Test
    void jsonFieldCountsAllExtractedRecordsInEachLine() throws Exception {
        config.put("json_field", Collections.singletonMap("id", "$.data[*].id"));
        responses.add("{\"data\":[{\"id\":1},{\"id\":2}]}\n");
        responses.add("{\"data\":[{\"id\":3}]}\n");
        read();
        assertIds(1, 2, 3);
        assertEquals(2, requests.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", ",\"next\":null", ",\"next\":\"\"", ",\"next\":\"c1\""})
    void cursorComparesFinalLineWithRequestCursor(String finalCursor) throws Exception {
        paging.put("page_type", "Cursor");
        paging.put("cursor_field", "cursor");
        paging.put("cursor_response_field", "$.next");
        config.put("content_field", "$.data");
        responses.add(
                "{\"data\":{\"id\":1},\"next\":\"c1\"}\n"
                        + "{\"data\":{\"id\":2},\"next\":\"c1\"}\n");
        responses.add("{\"data\":{\"id\":3}" + finalCursor + "}\n\n");
        read();
        assertIds(1, 2, 3);
        assertEquals(2, requests.get());
        assertEquals("page=1", queries.get(0));
        assertEquals(true, queries.get(1).contains("cursor=c1"));
    }

    @Test
    void nonMultilineArrayPaginationRetainsPageSizeSemantics() throws Exception {
        config.put("enable_multi_lines", false);
        config.put("format", "text");
        config.remove("schema");
        responses.add("[{\"id\":1},{\"id\":2}]");
        responses.add("[{\"id\":3}]");
        read();
        assertEquals(2, rows.size());
        assertEquals(2, requests.get());
    }

    @Test
    void textLinesDoNotRequireJsonForPageCounting() throws Exception {
        config.put("format", "text");
        config.remove("schema");
        responses.add("first\nsecond\n");
        responses.add("third\n");
        read();
        assertEquals(3, rows.size());
        assertEquals("third", rows.get(2).getField(0));
    }

    @Test
    void noPaginationRetainsEveryLine() throws Exception {
        config.remove("pageing");
        responses.add("{\"id\":1}\n{\"id\":2}\n");
        read();
        assertIds(1, 2);
        assertEquals(1, requests.get());
    }

    @Test
    void invalidRecordDoesNotSignalSuccessfulCompletion() {
        responses.add("{\"id\":1}\nnot-json\n");
        assertThrows(Exception.class, this::poll);
        verify(context, never()).signalNoMoreElement();
        assertEquals(1, requests.get());
    }

    private void assertIds(Integer... expected) {
        List<Integer> actual = new ArrayList<>();
        for (SeaTunnelRow row : rows) {
            actual.add((Integer) row.getField(0));
        }
        assertEquals(Arrays.asList(expected), actual);
    }

    private void read() throws Exception {
        poll();
        verify(context).signalNoMoreElement();
    }

    private void poll() throws Exception {
        HttpSource source = new HttpSource(ReadonlyConfig.fromMap(config));
        Collector<SeaTunnelRow> output =
                new Collector<SeaTunnelRow>() {
                    private final Object lock = new Object();

                    @Override
                    public void collect(SeaTunnelRow row) {
                        rows.add(row);
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return lock;
                    }
                };
        try (HttpSourceReader reader = (HttpSourceReader) source.createReader(context)) {
            reader.open();
            reader.pollNext(output);
        }
    }
}
