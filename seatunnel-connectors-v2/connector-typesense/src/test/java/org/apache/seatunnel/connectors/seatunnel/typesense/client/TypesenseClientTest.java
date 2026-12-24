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

package org.apache.seatunnel.connectors.seatunnel.typesense.client;

import org.apache.seatunnel.connectors.seatunnel.typesense.exception.TypesenseBulkImportException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;

class TypesenseClientTest {

    @Test
    void insertAcceptsAllSuccessfulResults() throws Exception {
        try (TestHttpServer server =
                new TestHttpServer("{\"success\":true}\n{\"success\":true}\n")) {
            server.start();

            TypesenseClient client = client(server);
            client.insert("collection", documents());

            Assertions.assertEquals(1, server.requestCount());
        }
    }

    @Test
    void insertReportsFailedDocumentIndexesWithoutDocumentContents() throws Exception {
        try (TestHttpServer server =
                new TestHttpServer(
                        "{\"success\":true}\n"
                                + "{\"success\":false,\"error\":\"invalid type\",\"code\":400}\n")) {
            server.start();

            TypesenseBulkImportException exception =
                    Assertions.assertThrows(
                            TypesenseBulkImportException.class,
                            () -> client(server).insert("collection", documents()));

            Assertions.assertEquals(
                    Collections.singletonList(1), exception.getFailedDocumentIndexes());
            Assertions.assertTrue(exception.isRetryable());
            Assertions.assertTrue(exception.getMessage().contains("invalid type"));
            Assertions.assertFalse(exception.getMessage().contains("secret-document"));
            Assertions.assertEquals(1, server.requestCount());
        }
    }

    @Test
    void insertRejectsMalformedResponseWithoutRetryingTheWholeBatch() throws Exception {
        try (TestHttpServer server = new TestHttpServer("{\"success\":true}\n")) {
            server.start();

            TypesenseBulkImportException exception =
                    Assertions.assertThrows(
                            TypesenseBulkImportException.class,
                            () -> client(server).insert("collection", documents()));

            Assertions.assertTrue(exception.getFailedDocumentIndexes().isEmpty());
            Assertions.assertFalse(exception.isRetryable());
            Assertions.assertEquals(1, server.requestCount());
        }
    }

    @Test
    void insertSkipsEmptyBatch() throws Exception {
        try (TestHttpServer server = new TestHttpServer("")) {
            server.start();

            client(server).insert("collection", Collections.emptyList());

            Assertions.assertEquals(0, server.requestCount());
        }
    }

    private TypesenseClient client(TestHttpServer server) {
        return TypesenseClient.createInstance(
                Collections.singletonList("localhost:" + server.port()), "api-key", "http");
    }

    private java.util.List<String> documents() {
        return Arrays.asList(
                "{\"id\":\"secret-document-1\",\"value\":1}",
                "{\"id\":\"secret-document-2\",\"value\":\"invalid\"}");
    }

    private static class TestHttpServer implements AutoCloseable {
        private final HttpServer server;
        private final byte[] responseBody;
        private final AtomicInteger requestCount = new AtomicInteger();

        private TestHttpServer(String response) throws IOException {
            this.server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            this.responseBody = response.getBytes(StandardCharsets.UTF_8);
            this.server.createContext(
                    "/",
                    exchange -> {
                        requestCount.incrementAndGet();
                        exchange.getRequestBody().close();
                        exchange.sendResponseHeaders(200, responseBody.length);
                        try (OutputStream outputStream = exchange.getResponseBody()) {
                            outputStream.write(responseBody);
                        }
                    });
        }

        private void start() {
            server.start();
        }

        private int port() {
            return server.getAddress().getPort();
        }

        private int requestCount() {
            return requestCount.get();
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
