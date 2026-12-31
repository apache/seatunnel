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
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpParameter;
import org.apache.seatunnel.connectors.seatunnel.http.source.HttpSource;
import org.apache.seatunnel.connectors.seatunnel.http.source.HttpSourceReader;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.sun.net.httpserver.HttpServer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Verifies wire bodies across text, streaming and buffered responses. Bare headers and explicit
 * form mode encode text fields; binary bodies remain raw unless form mode is explicitly enabled.
 */
@Timeout(15)
class HttpFormContentTypeTest {
    private HttpServer server;
    private String url;
    private final AtomicReference<String> body = new AtomicReference<>();
    private final AtomicReference<String> query = new AtomicReference<>();
    private final AtomicReference<String> encoding = new AtomicReference<>();
    private final List<String> contentTypes = new ArrayList<>();

    @BeforeEach
    void startServer() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/data",
                exchange -> {
                    try {
                        body.set(readBody(exchange.getRequestBody()));
                        query.set(exchange.getRequestURI().getRawQuery());
                        encoding.set(exchange.getRequestHeaders().getFirst("Content-Encoding"));
                        contentTypes.clear();
                        contentTypes.addAll(exchange.getRequestHeaders().get("Content-Type"));
                        byte[] response = "ok".getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(200, response.length);
                        exchange.getResponseBody().write(response);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        url = "http://127.0.0.1:" + server.getAddress().getPort() + "/data";
    }

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"application/x-www-form-urlencoded", "Application/X-Www-Form-Urlencoded"})
    void textBareHeaderRetainsObjectFormEncoding(String type) throws Exception {
        send(
                "text",
                "cOnTeNt-TyPe",
                type,
                "{\"filter\":\"a + b & ü\"}",
                Collections.singletonMap("page", "2"),
                false);
        assertEquals("filter=a+%2B+b+%26+%C3%BC", body.get());
        assertEquals("page=2", query.get());
        assertHeaders(type);
    }

    @ParameterizedTest
    @ValueSource(strings = {"binary", "buffered"})
    void binaryFormHeaderPreservesRawBodyUnlessFormModeIsEnabled(String mode) throws Exception {
        for (String type :
                Arrays.asList(
                        "application/x-www-form-urlencoded",
                        "Application/X-Www-Form-Urlencoded",
                        "application/x-www-form-urlencoded; charset=UTF-8")) {
            for (String raw :
                    Arrays.asList(
                            null,
                            "",
                            "{}",
                            "{\"filter\":\"x\"}",
                            "{\"filter\":{\"name\":\"ü\"},\"items\":[1,2]}",
                            "[1,2]",
                            "{invalid",
                            "name=A%2BB&filter=active&name=C+D")) {
                for (Map<String, String> params :
                        Arrays.asList(
                                Collections.<String, String>emptyMap(),
                                Collections.singletonMap("filter", "query value"))) {
                    send(mode, "cOnTeNt-TyPe", type, raw, params, false);
                    assertEquals(raw == null ? "" : raw, body.get());
                    assertEquals(params.isEmpty() ? null : "filter=query+value", query.get());
                    assertHeaders(type);
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"text", "binary", "buffered"})
    void declaredCharsetControlsFormEncoding(String mode) throws Exception {
        String type = "application/x-www-form-urlencoded; charset=ISO-8859-1";
        send(mode, "Content-Type", type, "{\"name\":\"café\"}", Collections.emptyMap(), true);
        assertEquals("name=caf%E9", body.get());
        assertHeaders(type);
    }

    @ParameterizedTest
    @ValueSource(strings = {"text", "binary", "buffered"})
    void keepParamsAsFormMergesAndOverridesWithoutDuplicateHeaders(String mode) throws Exception {
        String type = "application/x-www-form-urlencoded; charset=UTF-8";
        send(
                mode,
                "content-type",
                type,
                "{\"filter\":\"old\",\"name\":\"A B\"}",
                Collections.singletonMap("filter", "new"),
                true);
        Map<String, String> values = new HashMap<>();
        for (String pair : body.get().split("&")) {
            String[] parts = pair.split("=", 2);
            values.put(parts[0], URLDecoder.decode(parts[1], "UTF-8"));
        }
        Map<String, String> expected = new HashMap<>();
        expected.put("filter", "new");
        expected.put("name", "A B");
        assertEquals(expected, values);
        assertNull(query.get());
        assertHeaders(type);
    }

    @ParameterizedTest
    @ValueSource(strings = {"text", "binary", "buffered"})
    void alreadyEncodedParameterizedFormBodyIsPreserved(String mode) throws Exception {
        String type = "application/x-www-form-urlencoded; charset=UTF-8";
        String raw = "name=A%2BB&filter=active&name=C+D";
        send(mode, "Content-Type", type, raw, Collections.emptyMap(), false);
        assertEquals(raw, body.get());
        assertHeaders(type);
    }

    @ParameterizedTest
    @ValueSource(strings = {"text", "binary", "buffered"})
    void jsonAndCustomMediaTypesKeepNestedBodyVerbatim(String mode) throws Exception {
        String raw = "{\"data\":{\"type\":1},\"items\":[1,2]}";
        for (String type :
                Arrays.asList(
                        "application/json; charset=UTF-8",
                        "application/vnd.example+json",
                        "application/x-www-form-urlencoded; charset=UTF-8",
                        "Application/X-Www-Form-Urlencoded ; Charset=\"UTF-8\"",
                        "application/x-www-form-urlencoded; profile=example; charset=UTF-8")) {
            send(mode, "Content-Type", type, raw, Collections.emptyMap(), false);
            assertEquals(raw, body.get());
            assertHeaders(type);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"text", "binary", "buffered"})
    void keepParamsAsFormSupportsAbsentBody(String mode) throws Exception {
        String type = "application/x-www-form-urlencoded; charset=UTF-8";
        send(mode, "Content-Type", type, null, Collections.singletonMap("page", "2"), true);
        assertEquals("page=2", body.get());
        assertHeaders(type);
    }

    @ParameterizedTest
    @ValueSource(strings = {"text", "binary", "buffered"})
    void emptyParameterizedFormObjectIsPreserved(String mode) throws Exception {
        String type = "application/x-www-form-urlencoded; charset=UTF-8";
        send(mode, "Content-Type", type, "{}", Collections.emptyMap(), false);
        assertEquals("{}", body.get());
        assertHeaders(type);
    }

    @Test
    void bareHeaderRetainsUnbracedHoconBodySupport() throws Exception {
        send(
                "text",
                "Content-Type",
                "application/x-www-form-urlencoded",
                "filter: active",
                Collections.emptyMap(),
                false);
        assertEquals("filter=active", body.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"binary", "buffered"})
    void binaryBareFormHeaderPreservesAlreadyEncodedBody(String mode) throws Exception {
        String type = "application/x-www-form-urlencoded";
        String raw = "name=A%2BB&filter=active&name=C+D";
        send(mode, "Content-Type", type, raw, Collections.emptyMap(), false);
        assertEquals(raw, body.get());
        assertHeaders(type);
    }

    @ParameterizedTest
    @ValueSource(strings = {"text", "binary", "buffered"})
    void absentFormBodyKeepsParamsInQuery(String mode) throws Exception {
        String type = "application/x-www-form-urlencoded; charset=UTF-8";
        send(mode, "Content-Type", type, null, Collections.singletonMap("page", "2"), false);
        assertEquals("", body.get());
        assertEquals("page=2", query.get());
        assertHeaders(type);
    }

    private String readBody(InputStream input) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        byte[] buffer = new byte[1024];
        int length;
        while ((length = input.read(buffer)) != -1) {
            bytes.write(buffer, 0, length);
        }
        return new String(bytes.toByteArray(), StandardCharsets.UTF_8);
    }

    private void assertHeaders(String expected) {
        assertEquals(Collections.singletonList(expected), contentTypes);
        assertNull(encoding.get());
    }

    private void send(
            String mode,
            String header,
            String type,
            String requestBody,
            Map<String, String> params,
            boolean keepParamsAsForm)
            throws Exception {
        Map<String, String> headers = Collections.singletonMap(header, type);
        if ("buffered".equals(mode)) {
            HttpParameter parameter = new HttpParameter();
            parameter.setConnectTimeoutMs(1000);
            parameter.setSocketTimeoutMs(1000);
            try (HttpClientProvider client = new HttpClientProvider(parameter)) {
                assertEquals(
                        200,
                        client.executeBinary(
                                        url, "POST", headers, params, requestBody, keepParamsAsForm)
                                .getCode());
            }
            return;
        }
        Map<String, Object> config = new HashMap<>();
        config.put("url", url);
        config.put("format", mode);
        config.put("method", "POST");
        config.put("headers", headers);
        config.put("params", params);
        if (requestBody != null) {
            config.put("body", requestBody);
        }
        config.put("keep_params_as_form", keepParamsAsForm);
        config.put("binary_chunk_size", 3L);
        config.put("connect_timeout_ms", 1000);
        config.put("socket_timeout_ms", 1000);
        SingleSplitReaderContext context = mock(SingleSplitReaderContext.class);
        when(context.getBoundedness()).thenReturn(Boundedness.BOUNDED);
        HttpSource source = new HttpSource(ReadonlyConfig.fromMap(config));
        Collector<SeaTunnelRow> output =
                new Collector<SeaTunnelRow>() {
                    private final Object lock = new Object();

                    @Override
                    public void collect(SeaTunnelRow row) {}

                    @Override
                    public Object getCheckpointLock() {
                        return lock;
                    }
                };
        try (HttpSourceReader reader = (HttpSourceReader) source.createReader(context)) {
            reader.open();
            reader.pollNext(output);
        }
        verify(context).signalNoMoreElement();
    }
}
