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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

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
}
