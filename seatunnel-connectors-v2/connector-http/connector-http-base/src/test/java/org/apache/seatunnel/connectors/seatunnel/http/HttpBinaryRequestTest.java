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
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpClientProvider;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpResponse;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpParameter;
import org.apache.seatunnel.connectors.seatunnel.http.source.HttpSource;
import org.apache.seatunnel.connectors.seatunnel.http.source.HttpSourceReader;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.sun.net.httpserver.HttpServer;

import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Exercises POST query/form routing through streaming and buffered binary response paths. Captured
 * requests and reconstructed payloads must preserve the caller's parameters and body.
 */
@Timeout(15)
class HttpBinaryRequestTest {
    private static final byte[] PAYLOAD = {0, 1, 2, 3, -1};
    private HttpServer server;
    private String url;
    private final AtomicReference<String> query = new AtomicReference<>();
    private final AtomicReference<String> body = new AtomicReference<>();
    private final AtomicReference<String> method = new AtomicReference<>();
    private final AtomicReference<String> header = new AtomicReference<>();

    @BeforeEach
    void startServer() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/export.bin",
                exchange -> {
                    try {
                        query.set(exchange.getRequestURI().getRawQuery());
                        body.set(
                                new String(
                                        exchange.getRequestBody().readAllBytes(),
                                        StandardCharsets.UTF_8));
                        method.set(exchange.getRequestMethod());
                        header.set(exchange.getRequestHeaders().getFirst("X-Request-Id"));
                        exchange.getResponseHeaders()
                                .set("Content-Disposition", "attachment; filename=export.bin");
                        exchange.sendResponseHeaders(200, PAYLOAD.length);
                        exchange.getResponseBody().write(PAYLOAD);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        url = "http://127.0.0.1:" + server.getAddress().getPort() + "/export.bin?existing=ok";
    }

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void postPreservesQueryParameters(boolean streaming, boolean hasBody) throws Exception {
        String requestBody = hasBody ? "{\"filter\":{\"name\":\"中文\"}}" : null;
        execute(
                streaming,
                "POST",
                Collections.singletonMap("exportId", "a+b /"),
                requestBody,
                false);
        assertEquals("POST", method.get());
        assertEquals("existing=ok&exportId=a%2Bb+%2F", query.get());
        assertEquals(hasBody ? requestBody : "", body.get());
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void explicitFormModePreservesParametersAndBody(boolean streaming, boolean hasBody)
            throws Exception {
        execute(
                streaming,
                "POST",
                Collections.singletonMap("exportId", "123"),
                hasBody ? "{\"filter\":\"active\"}" : null,
                true);
        assertEquals("existing=ok", query.get());
        List<String> fields = new ArrayList<>(Arrays.asList(body.get().split("&")));
        Collections.sort(fields);
        assertEquals(
                hasBody
                        ? Arrays.asList("exportId=123", "filter=active")
                        : Collections.singletonList("exportId=123"),
                fields);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void getPreservesQueryParameters(boolean streaming) throws Exception {
        execute(streaming, "GET", Collections.singletonMap("exportId", "123"), null, false);
        assertEquals("GET", method.get());
        assertEquals("existing=ok&exportId=123", query.get());
        assertEquals("", body.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void postWithoutParametersPreservesBody(boolean streaming) throws Exception {
        execute(streaming, "POST", null, "{\"id\":1}", false);
        assertEquals("existing=ok", query.get());
        assertEquals("{\"id\":1}", body.get());
    }

    private void execute(
            boolean streaming,
            String requestMethod,
            Map<String, String> params,
            String requestBody,
            boolean form)
            throws Exception {
        Map<String, String> headers = new HashMap<>();
        headers.put("X-Request-Id", "test-request");
        if (streaming) {
            Map<String, Object> config = new HashMap<>();
            config.put("url", url);
            config.put("method", requestMethod);
            config.put("format", "binary");
            config.put("headers", headers);
            config.put("keep_params_as_form", form);
            config.put("binary_chunk_size", 3L);
            config.put("connect_timeout_ms", 1000);
            config.put("socket_timeout_ms", 1000);
            if (params != null) {
                config.put("params", params);
            }
            if (requestBody != null) {
                config.put("body", requestBody);
            }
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
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            for (int i = 0; i < rows.size(); i++) {
                assertEquals("export.bin", rows.get(i).getField(1));
                assertEquals((long) i, rows.get(i).getField(2));
                bytes.write((byte[]) rows.get(i).getField(0));
            }
            assertArrayEquals(PAYLOAD, bytes.toByteArray());
        } else {
            HttpParameter parameter = new HttpParameter();
            parameter.setConnectTimeoutMs(1000);
            parameter.setSocketTimeoutMs(1000);
            try (HttpClientProvider client = new HttpClientProvider(parameter)) {
                HttpResponse response =
                        client.executeBinary(
                                url, requestMethod, headers, params, requestBody, form);
                assertEquals(200, response.getCode());
                assertArrayEquals(PAYLOAD, response.getBodyBytes());
                assertEquals("attachment; filename=export.bin", response.getContentDisposition());
            }
        }
        assertEquals("test-request", header.get());
    }
}
