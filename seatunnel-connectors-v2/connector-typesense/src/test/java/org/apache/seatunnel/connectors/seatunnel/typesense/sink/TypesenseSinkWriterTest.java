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

package org.apache.seatunnel.connectors.seatunnel.typesense.sink;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.typesense.config.TypesenseBaseOptions;
import org.apache.seatunnel.connectors.seatunnel.typesense.config.TypesenseSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.typesense.exception.TypesenseConnectorException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.apache.seatunnel.api.table.type.BasicType.STRING_TYPE;

class TypesenseSinkWriterTest {

    private static final String COLLECTION = "docs";

    private HttpServer server;
    private final List<Request> requests = new CopyOnWriteArrayList<>();
    private volatile boolean failImports;
    private volatile String importResponse;

    @BeforeEach
    void startServer() throws IOException {
        failImports = false;
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", this::handle);
        server.start();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    @Test
    void updateThenDeleteFlushesUpsertBeforeDelete() throws Exception {
        TypesenseSinkWriter writer = createWriter(10, 1);

        writer.write(row("42", "updated", RowKind.UPDATE_AFTER));
        writer.write(row("42", "updated", RowKind.DELETE));
        writer.prepareCommit();

        Assertions.assertEquals(
                Arrays.asList(
                        "POST /collections/docs/documents/import?action=upsert",
                        "DELETE /collections/docs/documents/42"),
                requestLines());
        Assertions.assertTrue(requests.get(0).body.contains("\"id\":\"42\""));
        Assertions.assertTrue(requests.get(0).body.contains("\"name\":\"updated\""));
    }

    @Test
    void deleteThenUpdateKeepsDeleteFirst() throws Exception {
        TypesenseSinkWriter writer = createWriter(10, 1);

        writer.write(row("42", "updated", RowKind.DELETE));
        writer.write(row("42", "updated", RowKind.UPDATE_AFTER));
        writer.prepareCommit();

        Assertions.assertEquals(
                Arrays.asList(
                        "DELETE /collections/docs/documents/42",
                        "POST /collections/docs/documents/import?action=upsert"),
                requestLines());
        Assertions.assertTrue(requests.get(1).body.contains("\"id\":\"42\""));
        Assertions.assertTrue(requests.get(1).body.contains("\"name\":\"updated\""));
    }

    @Test
    void flushFailurePropagatesAndSkipsDelete() throws Exception {
        failImports = true;
        TypesenseSinkWriter writer = createWriter(10, 1);

        writer.write(row("42", "updated", RowKind.UPDATE_AFTER));

        Assertions.assertThrows(
                TypesenseConnectorException.class,
                () -> writer.write(row("42", "updated", RowKind.DELETE)));
        Assertions.assertEquals(
                Collections.singletonList("POST /collections/docs/documents/import?action=upsert"),
                requestLines());
    }

    @Test
    void incompleteImportResponseSkipsDeleteAndPreventsReplayOnClose() {
        importResponse = "{\"success\":true}\n";
        TypesenseSinkWriter writer = createWriter(10, 2);
        writer.write(row("1", "first", RowKind.INSERT));
        writer.write(row("2", "second", RowKind.UPDATE_AFTER));

        Assertions.assertThrows(
                TypesenseConnectorException.class,
                () -> writer.write(row("2", "second", RowKind.DELETE)));
        writer.close();

        Assertions.assertEquals(
                Collections.singletonList("POST /collections/docs/documents/import?action=upsert"),
                requestLines());
        Assertions.assertEquals(2, requestDocuments(0).size());
    }

    @Test
    void consecutiveUpsertsRemainBatched() throws Exception {
        TypesenseSinkWriter writer = createWriter(10, 1);

        writer.write(row("1", "one", RowKind.INSERT));
        writer.write(row("2", "two", RowKind.UPDATE_AFTER));
        writer.write(row("3", "three", RowKind.INSERT));

        Assertions.assertTrue(requests.isEmpty());
        writer.prepareCommit();

        Assertions.assertEquals(
                Collections.singletonList("POST /collections/docs/documents/import?action=upsert"),
                requestLines());
        List<String> documents = requestDocuments(0);
        Assertions.assertEquals(3, documents.size());
        Assertions.assertTrue(documents.get(0).contains("\"id\":\"1\""));
        Assertions.assertTrue(documents.get(1).contains("\"id\":\"2\""));
        Assertions.assertTrue(documents.get(2).contains("\"id\":\"3\""));
    }

    @Test
    void interleavedChangesAcrossDocumentIdsPreserveOrder() throws Exception {
        TypesenseSinkWriter writer = createWriter(10, 1);

        writer.write(row("1", "first", RowKind.UPDATE_AFTER));
        writer.write(row("2", "second", RowKind.UPDATE_AFTER));
        writer.write(row("2", "second", RowKind.DELETE));
        writer.write(row("1", "third", RowKind.UPDATE_AFTER));
        writer.write(row("1", "third", RowKind.DELETE));
        writer.prepareCommit();

        Assertions.assertEquals(
                Arrays.asList(
                        "POST /collections/docs/documents/import?action=upsert",
                        "DELETE /collections/docs/documents/2",
                        "POST /collections/docs/documents/import?action=upsert",
                        "DELETE /collections/docs/documents/1"),
                requestLines());
        List<String> firstBatch = requestDocuments(0);
        Assertions.assertEquals(2, firstBatch.size());
        Assertions.assertTrue(firstBatch.get(0).contains("\"id\":\"1\""));
        Assertions.assertTrue(firstBatch.get(0).contains("\"name\":\"first\""));
        Assertions.assertTrue(firstBatch.get(1).contains("\"id\":\"2\""));
        Assertions.assertTrue(firstBatch.get(1).contains("\"name\":\"second\""));
        List<String> secondBatch = requestDocuments(2);
        Assertions.assertEquals(1, secondBatch.size());
        Assertions.assertTrue(secondBatch.get(0).contains("\"id\":\"1\""));
        Assertions.assertTrue(secondBatch.get(0).contains("\"name\":\"third\""));
    }

    private void handle(HttpExchange exchange) throws IOException {
        String method = exchange.getRequestMethod();
        String path = exchange.getRequestURI().getPath();
        String query = exchange.getRequestURI().getRawQuery();
        String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        requests.add(new Request(method, path, query, body));
        if (path.endsWith("/documents/import")) {
            if (failImports) {
                reply(exchange, 400, "{\"message\":\"import failed\"}");
            } else if (importResponse != null) {
                reply(exchange, 200, importResponse);
            } else {
                int documentCount = body.split("\n").length;
                reply(exchange, 200, "{\"success\":true}\n".repeat(documentCount));
            }
        } else if ("DELETE".equals(method)) {
            reply(exchange, 200, "{\"id\":\"deleted\"}");
        } else {
            reply(exchange, 404, "{\"message\":\"not found\"}");
        }
    }

    private static void reply(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }

    private TypesenseSinkWriter createWriter(int maxBatchSize, int maxRetryCount) {
        Map<String, Object> config = new HashMap<>();
        config.put(
                TypesenseBaseOptions.HOSTS.key(),
                Collections.singletonList("127.0.0.1:" + server.getAddress().getPort()));
        config.put(TypesenseBaseOptions.APIKEY.key(), "test-api-key");
        config.put(TypesenseBaseOptions.PROTOCOL.key(), "http");
        config.put(TypesenseSinkOptions.COLLECTION.key(), COLLECTION);
        config.put(TypesenseSinkOptions.PRIMARY_KEYS.key(), Collections.singletonList("id"));

        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.builder()
                                        .name("id")
                                        .dataType(STRING_TYPE)
                                        .nullable(false)
                                        .build())
                        .column(
                                PhysicalColumn.builder()
                                        .name("name")
                                        .dataType(STRING_TYPE)
                                        .nullable(true)
                                        .build())
                        .build();
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("typesense", "default", COLLECTION),
                        schema,
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "");
        return new TypesenseSinkWriter(
                null, catalogTable, ReadonlyConfig.fromMap(config), maxBatchSize, maxRetryCount);
    }

    private static SeaTunnelRow row(String id, String name, RowKind rowKind) {
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {id, name});
        row.setRowKind(rowKind);
        return row;
    }

    private List<String> requestLines() {
        List<String> lines = new ArrayList<>();
        for (Request request : requests) {
            String line = request.method + " " + request.path;
            if (request.query != null) {
                line += "?" + request.query;
            }
            lines.add(line);
        }
        return lines;
    }

    private List<String> requestDocuments(int requestIndex) {
        String body = requests.get(requestIndex).body;
        return Arrays.asList(body.split("\n"));
    }

    private static final class Request {
        private final String method;
        private final String path;
        private final String query;
        private final String body;

        private Request(String method, String path, String query, String body) {
            this.method = method;
            this.path = path;
            this.query = query;
            this.body = body;
        }
    }
}
