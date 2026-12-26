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
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorException;
import org.apache.seatunnel.connectors.seatunnel.http.source.HttpSource;
import org.apache.seatunnel.connectors.seatunnel.http.source.HttpSourceReader;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Exercises response-level termination and row publication using bounded loopback requests. Empty
 * pages finish, full multiline pages continue, and malformed records remain failures.
 */
@Timeout(15)
class HttpSourceEmptyResponseTest {
    private HttpServer server;
    private final AtomicInteger requests = new AtomicInteger();
    private final List<String> queries = Collections.synchronizedList(new ArrayList<>());
    private final Map<String, Object> config = new HashMap<>();
    private final Map<String, Object> paging = new HashMap<>();
    private final List<SeaTunnelRow> rows = new ArrayList<>();
    private final SingleSplitReaderContext context = mock(SingleSplitReaderContext.class);

    @BeforeEach
    void configureSource() {
        when(context.getBoundedness()).thenReturn(Boundedness.BOUNDED);
        config.put("connect_timeout_ms", 1000);
        config.put("socket_timeout_ms", 1000);
        config.put("keep_page_param_as_http_param", true);
        config.put("format", "text");
        paging.put("page_type", "PageNumber");
        paging.put("page_field", "page");
        paging.put("batch_size", 1);
        config.put("pageing", paging);
    }

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @CsvSource({"200,text", "204,text", "200,json", "204,json"})
    void emptyPagesRespectExplicitPageLimit(int status, String format) throws Exception {
        setFormat(format);
        paging.put("total_page_size", 2L);
        startServer(status, 2, false);
        read();
        assertEquals(2, requests.get());
        assertEquals(Arrays.asList("page=1", "page=2"), queries);
        assertTrue(rows.isEmpty());
        verify(context).signalNoMoreElement();
    }

    @ParameterizedTest
    @CsvSource({"200,text", "204,text", "200,json", "204,json"})
    void emptyPageStopsWhenTotalIsUnknown(int status, String format) throws Exception {
        setFormat(format);
        startServer(status, 1, false);
        read();
        assertEquals(1, requests.get());
        assertTrue(rows.isEmpty());
        verify(context).signalNoMoreElement();
    }

    @ParameterizedTest
    @ValueSource(ints = {200, 204})
    void emptyResponseStopsCursorPagination(int status) throws Exception {
        paging.put("page_type", "Cursor");
        paging.put("cursor_field", "cursor");
        paging.put("cursor_response_field", "$.next");
        startServer(status, 1, false);
        read();
        assertEquals(1, requests.get());
        assertTrue(rows.isEmpty());
        verify(context).signalNoMoreElement();
    }

    @ParameterizedTest
    @ValueSource(ints = {200, 204})
    void emptyIntermediatePageDoesNotDiscardLaterRows(int status) throws Exception {
        setFormat("json");
        paging.put("total_page_size", 2L);
        startServer(status, 2, true);
        read();
        assertEquals(2, requests.get());
        assertEquals(Arrays.asList("page=1", "page=2"), queries);
        assertEquals(1, rows.size());
        assertEquals(2, rows.get(0).getField(0));
        verify(context).signalNoMoreElement();
    }

    @Test
    void unpaginatedEmptyResponseFinishesNormally() throws Exception {
        config.remove("pageing");
        startServer(204, 1, false);
        read();
        assertEquals(1, requests.get());
        assertTrue(rows.isEmpty());
        verify(context).signalNoMoreElement();
    }

    @Test
    void unsuccessfulResponseStillFails() throws Exception {
        paging.put("total_page_size", 2L);
        startServer(500, 1, false);
        HttpConnectorException exception = assertThrows(HttpConnectorException.class, this::read);
        assertTrue(exception.getMessage().contains("500"));
        assertEquals(1, requests.get());
        assertTrue(rows.isEmpty());
        verify(context, never()).signalNoMoreElement();
    }

    private void setFormat(String format) {
        config.put("format", format);
        if ("json".equals(format)) {
            config.put(
                    "schema",
                    Collections.singletonMap("fields", Collections.singletonMap("id", "int")));
            config.put("content_field", "$.data");
        }
    }

    private void read() throws Exception {
        Collector<SeaTunnelRow> collector =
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
        HttpSource source = new HttpSource(ReadonlyConfig.fromMap(config));
        try (HttpSourceReader reader = (HttpSourceReader) source.createReader(context)) {
            reader.open();
            reader.pollNext(collector);
        }
    }

    private void startServer(int emptyStatus, int expectedRequests, boolean secondPageHasData)
            throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/pages",
                exchange -> {
                    try {
                        int count = requests.incrementAndGet();
                        queries.add(exchange.getRequestURI().getRawQuery());
                        // Fail an extra request so a pagination regression cannot hang the test
                        // suite.
                        if (count > expectedRequests) {
                            exchange.sendResponseHeaders(500, -1);
                        } else if (secondPageHasData && count == 2) {
                            byte[] data = "{\"data\":{\"id\":2}}".getBytes(StandardCharsets.UTF_8);
                            exchange.sendResponseHeaders(200, data.length);
                            exchange.getResponseBody().write(data);
                        } else {
                            exchange.sendResponseHeaders(emptyStatus, -1);
                        }
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        config.put("url", "http://127.0.0.1:" + server.getAddress().getPort() + "/pages");
    }
}
