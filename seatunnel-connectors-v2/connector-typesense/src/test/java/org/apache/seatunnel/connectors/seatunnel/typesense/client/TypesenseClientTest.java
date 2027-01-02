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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.typesense.config.TypesenseBaseOptions;
import org.apache.seatunnel.connectors.seatunnel.typesense.exception.TypesenseBulkImportException;
import org.apache.seatunnel.connectors.seatunnel.typesense.exception.TypesenseConnectorException;
import org.apache.seatunnel.connectors.seatunnel.typesense.sink.TypesenseSinkWriter;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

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
                                + "{\"success\":false,\"error\":\"invalid type for secret-document-2\",\"code\":400}\n")) {
            server.start();

            TypesenseBulkImportException exception =
                    Assertions.assertThrows(
                            TypesenseBulkImportException.class,
                            () -> client(server).insert("orders", documents()));

            Assertions.assertEquals(
                    Collections.singletonList(1), exception.getFailedDocumentIndexes());
            Assertions.assertTrue(exception.isRetryable());
            Assertions.assertTrue(exception.getMessage().contains("collection orders"));
            Assertions.assertTrue(exception.getMessage().contains("document index 1 (code 400)"));
            Assertions.assertFalse(exception.getMessage().contains("secret-document"));
            Assertions.assertEquals(1, server.requestCount());
        }
    }

    @Test
    void insertOmitsUntrustedErrorCodes() throws Exception {
        try (TestHttpServer server =
                new TestHttpServer(
                        "{\"success\":false,\"code\":\"secret-document-1\"}\n"
                                + "{\"success\":false,\"code\":123456789}\n")) {
            server.start();

            TypesenseBulkImportException exception =
                    Assertions.assertThrows(
                            TypesenseBulkImportException.class,
                            () -> client(server).insert("orders", documents()));

            Assertions.assertEquals(Arrays.asList(0, 1), exception.getFailedDocumentIndexes());
            Assertions.assertTrue(exception.getMessage().contains("orders"));
            Assertions.assertFalse(exception.getMessage().contains("secret-document"));
            Assertions.assertFalse(exception.getMessage().contains("123456789"));
        }
    }

    @Test
    void closeOnlyResendsRejectedDocumentsAfterRetriesAreExhausted() throws Exception {
        String accepted = "{\"success\":true}\n";
        String rejected = "{\"success\":false,\"code\":400}\n";
        try (TestHttpServer server = new TestHttpServer(accepted + rejected, rejected, accepted)) {
            server.start();
            TypesenseSinkWriter writer = writerWithTwoDocuments(server);

            Assertions.assertThrows(TypesenseConnectorException.class, writer::prepareCommit);
            Assertions.assertEquals(2, server.requestCount());
            writer.close();

            String first = "{\"content\":\"first\"}\n";
            String second = "{\"content\":\"second\"}\n";
            Assertions.assertEquals(Arrays.asList(first + second, second, second), server.requests);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"{\"success\":true}\n", "{\"success\":true}\n{invalid}\n"})
    void closeDoesNotReplayAnAmbiguousImport(String response) throws Exception {
        try (TestHttpServer server =
                new TestHttpServer(response, "{\"success\":true}\n{\"success\":true}\n")) {
            server.start();
            TypesenseSinkWriter writer = writerWithTwoDocuments(server);

            TypesenseConnectorException failure =
                    Assertions.assertThrows(
                            TypesenseConnectorException.class, writer::prepareCommit);
            TypesenseBulkImportException cause =
                    Assertions.assertInstanceOf(
                            TypesenseBulkImportException.class, failure.getCause());
            Assertions.assertFalse(cause.isRetryable());
            Assertions.assertEquals(1, server.requestCount());
            Assertions.assertThrows(TypesenseConnectorException.class, writer::prepareCommit);
            Assertions.assertThrows(
                    TypesenseConnectorException.class,
                    () -> writer.write(new SeaTunnelRow(new Object[] {"third"})));
            writer.close();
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

    private TypesenseSinkWriter writerWithTwoDocuments(TestHttpServer server) {
        ReadonlyConfig config =
                ReadonlyConfig.fromMap(
                        Map.of(
                                TypesenseBaseOptions.HOSTS.key(),
                                Collections.singletonList("localhost:" + server.port()),
                                TypesenseBaseOptions.APIKEY.key(),
                                "api-key"));
        TypesenseSinkWriter writer =
                new TypesenseSinkWriter(
                        null, CatalogTableUtil.buildSimpleTextTable(), config, 10, 2);
        writer.write(new SeaTunnelRow(new Object[] {"first"}));
        writer.write(new SeaTunnelRow(new Object[] {"second"}));
        return writer;
    }

    private List<String> documents() {
        return Arrays.asList(
                "{\"id\":\"secret-document-1\",\"value\":1}",
                "{\"id\":\"secret-document-2\",\"value\":\"invalid\"}");
    }

    private static class TestHttpServer implements AutoCloseable {
        private final HttpServer server;
        private final List<String> requests = new CopyOnWriteArrayList<>();

        private TestHttpServer(String... responses) throws IOException {
            this.server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            this.server.createContext(
                    "/",
                    exchange -> {
                        int index = requests.size();
                        requests.add(
                                new String(
                                        exchange.getRequestBody().readAllBytes(),
                                        StandardCharsets.UTF_8));
                        byte[] responseBody =
                                responses[Math.min(index, responses.length - 1)].getBytes(
                                        StandardCharsets.UTF_8);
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
            return requests.size();
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
