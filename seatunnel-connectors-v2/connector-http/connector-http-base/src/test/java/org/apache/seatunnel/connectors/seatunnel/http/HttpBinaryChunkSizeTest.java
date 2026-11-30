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
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorException;
import org.apache.seatunnel.connectors.seatunnel.http.source.BinaryResponseCollector;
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
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Checks invalid streaming sizes before network I/O and reconstructs valid chunked payloads.
 * Integer bounds are checked without allocating a maximum-sized buffer; buffered behavior is kept.
 */
@Timeout(15)
class HttpBinaryChunkSizeTest {
    private static final byte[] PAYLOAD = {1, 2, 3, 4, 5};
    private HttpServer server;
    private String url;
    private final AtomicInteger requests = new AtomicInteger();
    private final Map<String, Object> config = new HashMap<>();
    private final List<SeaTunnelRow> rows = new ArrayList<>();

    @BeforeEach
    void startServer() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/file.bin",
                exchange -> {
                    try {
                        requests.incrementAndGet();
                        exchange.sendResponseHeaders(200, PAYLOAD.length);
                        exchange.getResponseBody().write(PAYLOAD);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        url = "http://127.0.0.1:" + server.getAddress().getPort() + "/file.bin";
        config.put("url", url);
        config.put("format", "binary");
        config.put("connect_timeout_ms", 1000);
        config.put("socket_timeout_ms", 1000);
    }

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {Long.MIN_VALUE, -1L, 0L, 2147483648L, 4294967296L, Long.MAX_VALUE})
    void rejectsInvalidSizeWithAndWithoutSchema(long size) {
        config.put("binary_chunk_size", size);
        assertInvalidConfiguration(size);
        config.put(
                "schema",
                Collections.singletonMap("fields", Collections.singletonMap("data", "bytes")));
        assertInvalidConfiguration(size);
        assertEquals(0, requests.get());
    }

    private void assertInvalidConfiguration(long size) {
        HttpConnectorException error =
                assertThrows(
                        HttpConnectorException.class,
                        () -> new HttpSource(ReadonlyConfig.fromMap(config)));
        assertTrue(error.getMessage().contains("binary_chunk_size"));
        assertTrue(error.getMessage().contains(String.valueOf(size)));
        assertTrue(error.getMessage().contains("2147483647"));
    }

    @ParameterizedTest
    @ValueSource(longs = {-1L, 0L, 2147483648L, 4294967296L})
    void directStreamingRejectsInvalidSizeBeforeIo(long size) throws Exception {
        try (HttpClientProvider client = new HttpClientProvider(new HttpParameter())) {
            assertThrows(
                    HttpConnectorException.class,
                    () ->
                            client.executeBinaryStreaming(
                                    url,
                                    "GET",
                                    Collections.emptyMap(),
                                    Collections.emptyMap(),
                                    null,
                                    false,
                                    size,
                                    url,
                                    row -> rows.add(new SeaTunnelRow(row))));
        }
        assertEquals(0, requests.get());
        assertTrue(rows.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(longs = {1L, 3L, 5L, 10L})
    void validSizesPreservePayloadAndPartIndices(long size) throws Exception {
        config.put("binary_chunk_size", size);
        read();
        assertPayload(size);
    }

    @Test
    void defaultSizePreservesPayload() throws Exception {
        read();
        assertPayload(HttpSourceOptions.BINARY_CHUNK_SIZE.defaultValue());
    }

    @Test
    void acceptsRepresentableUpperBoundWithoutAllocatingBuffer() {
        config.put("binary_chunk_size", (long) Integer.MAX_VALUE);
        assertNotNull(new HttpSource(ReadonlyConfig.fromMap(config)));
        assertEquals(0, requests.get());
    }

    @Test
    void textModeDoesNotValidateUnusedChunkSize() {
        config.put("format", "text");
        config.put("binary_chunk_size", 0L);
        assertNotNull(new HttpSource(ReadonlyConfig.fromMap(config)));
    }

    @ParameterizedTest
    @ValueSource(longs = {-1L, 0L})
    void bufferedCollectorRetainsNonpositiveSizeMeaning(long size) {
        BinaryResponseCollector.collect(
                new HttpResponse(200, PAYLOAD, null), url, size, collector());
        assertEquals(1, rows.size());
        assertArrayEquals(PAYLOAD, (byte[]) rows.get(0).getField(0));
    }

    private void assertPayload(long size) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        for (int i = 0; i < rows.size(); i++) {
            SeaTunnelRow row = rows.get(i);
            byte[] chunk = (byte[]) row.getField(0);
            assertTrue(chunk.length > 0 && chunk.length <= size);
            assertEquals("file.bin", row.getField(1));
            assertEquals((long) i, row.getField(2));
            bytes.write(chunk);
        }
        assertArrayEquals(PAYLOAD, bytes.toByteArray());
        assertEquals(1, requests.get());
    }

    private void read() throws Exception {
        SingleSplitReaderContext context = mock(SingleSplitReaderContext.class);
        when(context.getBoundedness()).thenReturn(Boundedness.BOUNDED);
        HttpSource source = new HttpSource(ReadonlyConfig.fromMap(config));
        try (HttpSourceReader reader = (HttpSourceReader) source.createReader(context)) {
            reader.open();
            reader.pollNext(collector());
        }
        verify(context).signalNoMoreElement();
    }

    private Collector<SeaTunnelRow> collector() {
        return new Collector<SeaTunnelRow>() {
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
    }
}
