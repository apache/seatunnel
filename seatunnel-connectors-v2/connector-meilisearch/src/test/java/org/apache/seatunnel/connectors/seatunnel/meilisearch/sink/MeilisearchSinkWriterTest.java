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

package org.apache.seatunnel.connectors.seatunnel.meilisearch.sink;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonGenerator;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.format.json.JsonSerializationSchema;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MeilisearchSinkWriterTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void reportsWhetherTaskIdWasReceivedBeforeTimeout(boolean receivedTaskId) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean requestHeld = new AtomicBoolean();
        server.createContext(
                "/",
                exchange -> {
                    try {
                        if (receivedTaskId && "POST".equals(exchange.getRequestMethod())) {
                            exchange.getRequestBody().readAllBytes();
                            byte[] response = "{\"taskUid\":42}".getBytes(StandardCharsets.UTF_8);
                            exchange.sendResponseHeaders(202, response.length);
                            exchange.getResponseBody().write(response);
                            return;
                        }
                        boolean expectedRequest =
                                receivedTaskId
                                        ? exchange.getRequestURI().getPath().equals("/tasks/42")
                                                && "GET".equals(exchange.getRequestMethod())
                                        : exchange.getRequestURI()
                                                        .getPath()
                                                        .equals("/indexes/products/documents")
                                                && "POST".equals(exchange.getRequestMethod());
                        requestHeld.set(expectedRequest);
                        release.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        try {
            ReadonlyConfig config =
                    ReadonlyConfig.fromMap(
                            Map.of(
                                    "host",
                                    "http://127.0.0.1:" + server.getAddress().getPort(),
                                    "index",
                                    "products",
                                    "primary_key",
                                    "id",
                                    "request_timeout",
                                    2000));
            SeaTunnelRowType type =
                    new SeaTunnelRowType(
                            new String[] {"id"},
                            new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE});
            MeilisearchSinkWriter writer = new MeilisearchSinkWriter(type, config);
            try {
                writer.write(new SeaTunnelRow(new Object[] {"sku-42"}));
                IOException failure =
                        assertThrows(IOException.class, () -> writer.prepareCommit(7));
                assertTrue(requestHeld.get(), "expected the request to reach the server");
                assertEquals(
                        receivedTaskId
                                ? "Timed out waiting for Meilisearch task 42"
                                : "Timed out submitting Meilisearch batch (delivery unknown)",
                        failure.getMessage());
            } finally {
                writer.close();
            }
        } finally {
            release.countDown();
            server.stop(0);
        }
    }

    @ParameterizedTest
    @CsvSource({"POST,202,false", "GET,200,true", "POST,503,true"})
    void rejectsOversizedResponsesBeforeTheBodyEnds(String method, int status, boolean chunked)
            throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        CountDownLatch release = new CountDownLatch(1);
        server.createContext(
                "/",
                exchange -> {
                    try {
                        exchange.getRequestBody().readAllBytes();
                        if (!method.equals(exchange.getRequestMethod())) {
                            byte[] reply = "{\"taskUid\":42}".getBytes(StandardCharsets.UTF_8);
                            exchange.sendResponseHeaders(202, reply.length);
                            exchange.getResponseBody().write(reply);
                            return;
                        }
                        exchange.sendResponseHeaders(status, chunked ? 0 : 65537);
                        if (chunked) {
                            exchange.getResponseBody().write(new byte[65537]);
                            exchange.getResponseBody().flush();
                        }
                        // A bounded consumer must fail before the peer finishes the response.
                        release.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        MeilisearchSinkWriter writer = writer(server.getAddress().getPort(), 64);
        try {
            writer.write(row("a"));
            IOException error = assertThrows(IOException.class, writer::prepareCommit);
            assertEquals("Meilisearch response exceeds 65536 bytes", error.getMessage());
            assertEquals(
                    "A previous Meilisearch batch failed",
                    assertThrows(IOException.class, writer::prepareCommit).getMessage());
        } finally {
            release.countDown();
            server.stop(0);
            writer.close();
        }
    }

    @Test
    void acceptsExactlyTheResponseLimit() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/",
                exchange -> {
                    try {
                        exchange.getRequestBody().readAllBytes();
                        boolean post = "POST".equals(exchange.getRequestMethod());
                        String json = post ? "{\"taskUid\":42}" : "{\"status\":\"succeeded\"}";
                        byte[] body =
                                (json + " ".repeat(65536 - json.length()))
                                        .getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(post ? 202 : 200, post ? body.length : 0);
                        exchange.getResponseBody().write(body);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        MeilisearchSinkWriter writer = writer(server.getAddress().getPort(), 64);
        try {
            writer.write(row("a"));
            writer.prepareCommit();
        } finally {
            server.stop(0);
            writer.close();
        }
    }

    @Test
    void splitsAtTheUtf8ByteLimitAndWaitsForEachTask() throws Exception {
        List<String> requests = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/",
                exchange -> {
                    boolean post = "POST".equals(exchange.getRequestMethod());
                    String request =
                            post
                                    ? new String(
                                            exchange.getRequestBody().readAllBytes(),
                                            StandardCharsets.UTF_8)
                                    : exchange.getRequestURI().getPath();
                    requests.add(request);
                    byte[] reply =
                            (post ? "{\"taskUid\":42}" : "{\"status\":\"succeeded\"}")
                                    .getBytes(StandardCharsets.UTF_8);
                    try {
                        exchange.sendResponseHeaders(post ? 202 : 200, reply.length);
                        exchange.getResponseBody().write(reply);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        String pair = "[{\"id\":\"é\"},{\"id\":\"b\"}]";
        int limit = pair.getBytes(StandardCharsets.UTF_8).length;
        MeilisearchSinkWriter writer = writer(server.getAddress().getPort(), limit);
        try {
            writer.write(row("é"));
            writer.write(row("b"));
            writer.write(row("c"));
            assertEquals(List.of(pair, "/tasks/42"), requests);
            writer.prepareCommit(7);
            assertEquals(List.of(pair, "/tasks/42", "[{\"id\":\"c\"}]", "/tasks/42"), requests);
        } finally {
            writer.close();
            server.stop(0);
        }
    }

    @Test
    void rejectsASingleOversizedDocumentBeforeSubmission() throws Exception {
        // A single row with this value needs one byte more than the configured request limit.
        String value = "private-é";
        int limit = ("[{\"id\":\"" + value + "\"}]").getBytes(StandardCharsets.UTF_8).length - 1;
        MeilisearchSinkWriter writer = writer(1, limit);
        try {
            writer.write(row("a"));
            IOException error = assertThrows(IOException.class, () -> writer.write(row(value)));
            assertEquals(
                    "Meilisearch document exceeds max_batch_bytes (" + limit + ")",
                    error.getMessage());
            assertEquals(
                    "A previous Meilisearch batch failed",
                    assertThrows(IOException.class, writer::prepareCommit).getMessage());
        } finally {
            writer.close();
        }
    }

    @Test
    void streamsNestedValuesInTheSeaTunnelJsonFormat() throws Exception {
        SeaTunnelRowType nested =
                new SeaTunnelRowType(
                        new String[] {"bytes", "items", "price"},
                        new SeaTunnelDataType<?>[] {
                            PrimitiveByteArrayType.INSTANCE,
                            ArrayType.STRING_ARRAY_TYPE,
                            new DecimalType(12, 2)
                        });
        SeaTunnelRowType type =
                new SeaTunnelRowType(
                        new String[] {"id", "attributes"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.STRING_TYPE, new MapType<>(BasicType.INT_TYPE, nested)
                        });
        SeaTunnelRow row =
                new SeaTunnelRow(
                        new Object[] {
                            "a",
                            Map.of(
                                    7,
                                    new SeaTunnelRow(
                                            new Object[] {
                                                new byte[] {1, 2, 3},
                                                new String[] {"é", null, "\""},
                                                new BigDecimal("1E+3")
                                            }))
                        });
        JsonSerializationSchema reference = new JsonSerializationSchema(type);
        byte[] expected = reference.serialize(row);
        RequestBuffer buffer = new RequestBuffer(expected.length);
        try (JsonGenerator json = reference.getMapper().getFactory().createGenerator(buffer)) {
            json.enable(JsonGenerator.Feature.WRITE_BIGDECIMAL_AS_PLAIN);
            DocumentEncoder.forType(type, reference.getMapper()).write(json, row);
        }
        assertArrayEquals(expected, buffer.asEntity().getContent().readAllBytes());
    }

    @Test
    void rejectsAnInvalidBatchByteLimit() {
        assertThrows(IllegalArgumentException.class, () -> writer(1, 3));
    }

    private static SeaTunnelRow row(String id) {
        return new SeaTunnelRow(new Object[] {id});
    }

    private static MeilisearchSinkWriter writer(int port, int limit) {
        SeaTunnelRowType type =
                new SeaTunnelRowType(
                        new String[] {"id"}, new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE});
        return new MeilisearchSinkWriter(
                type,
                ReadonlyConfig.fromMap(
                        Map.of(
                                "host",
                                "http://127.0.0.1:" + port,
                                "index",
                                "products",
                                "primary_key",
                                "id",
                                "max_batch_bytes",
                                limit)));
    }
}
