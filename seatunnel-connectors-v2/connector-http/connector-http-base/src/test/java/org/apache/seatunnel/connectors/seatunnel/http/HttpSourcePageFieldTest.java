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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Checks default page requests across locations while explicit fields and cursor mode stay intact.
 * Distinct observed page numbers detect accidental duplicate-page reads.
 */
@Timeout(15)
class HttpSourcePageFieldTest {
    private HttpServer server;
    private final List<String> queries = Collections.synchronizedList(new ArrayList<>());
    private final List<String> headers = Collections.synchronizedList(new ArrayList<>());
    private final List<String> bodies = Collections.synchronizedList(new ArrayList<>());
    private final Map<String, Object> config = new HashMap<>();
    private final Map<String, Object> paging = new HashMap<>();

    @BeforeEach
    void startServer() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/pages",
                exchange -> {
                    try {
                        queries.add(exchange.getRequestURI().getRawQuery());
                        headers.add(exchange.getRequestHeaders().getFirst("page"));
                        bodies.add(
                                new String(
                                        exchange.getRequestBody().readAllBytes(),
                                        StandardCharsets.UTF_8));
                        byte[] data = "[{\"id\":1}]".getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(200, data.length);
                        exchange.getResponseBody().write(data);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        config.put(
                "url", "http://127.0.0.1:" + server.getAddress().getPort() + "/pages?existing=ok");
        config.put("format", "text");
        config.put("connect_timeout_ms", 1000);
        config.put("socket_timeout_ms", 1000);
        paging.put("total_page_size", 2L);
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
    @ValueSource(strings = {"auto-query", "params", "headers", "body", "body-placeholder"})
    void omittedPageFieldUsesDeclaredDefault(String location) throws Exception {
        switch (location) {
            case "auto-query":
                config.put("keep_page_param_as_http_param", true);
                break;
            case "params":
            case "headers":
                config.put(location, Collections.singletonMap("page", "0"));
                break;
            default:
                config.put("method", "POST");
                config.put("body", "body".equals(location) ? "{\"page\":0}" : "{\"page\":${page}}");
                paging.put("use_placeholder_replacement", "body-placeholder".equals(location));
        }
        assertEquals(2, read());
        if (location.startsWith("body")) {
            assertEquals(Arrays.asList("{\"page\":1}", "{\"page\":2}"), bodies);
        } else if ("headers".equals(location)) {
            assertEquals(Arrays.asList("1", "2"), headers);
        } else {
            assertEquals(Arrays.asList("existing=ok&page=1", "existing=ok&page=2"), queries);
        }
    }

    @Test
    void explicitCustomFieldAndStartPageArePreserved() throws Exception {
        paging.put("page_field", "pageNo");
        paging.put("start_page_number", 3L);
        paging.put("total_page_size", 4L);
        config.put("keep_page_param_as_http_param", true);
        assertEquals(2, read());
        assertEquals(Arrays.asList("existing=ok&pageNo=3", "existing=ok&pageNo=4"), queries);
    }

    @Test
    void explicitPageNumberTypeUsesDefaultField() throws Exception {
        paging.put("page_type", "PageNumber");
        config.put("keep_page_param_as_http_param", true);
        assertEquals(2, read());
        assertEquals(Arrays.asList("existing=ok&page=1", "existing=ok&page=2"), queries);
    }

    @Test
    void cursorDoesNotGainAPageNumberParameter() throws Exception {
        paging.put("page_type", "Cursor");
        paging.put("cursor_field", "cursor");
        paging.put("cursor_response_field", "$.next");
        config.put("keep_page_param_as_http_param", true);
        assertEquals(1, read());
        assertEquals(Collections.singletonList("existing=ok"), queries);
    }

    private int read() throws Exception {
        SingleSplitReaderContext context = mock(SingleSplitReaderContext.class);
        when(context.getBoundedness()).thenReturn(Boundedness.BOUNDED);
        List<SeaTunnelRow> rows = new ArrayList<>();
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
        verify(context).signalNoMoreElement();
        return rows.size();
    }
}
