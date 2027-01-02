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

package org.apache.seatunnel.connectors.seatunnel.google.drive;

import org.apache.seatunnel.connectors.seatunnel.google.drive.GoogleDriveHttpTransport.Response;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;

class GoogleDriveHttpTransportTest {
    @Test
    void sendsBearerTokenAndReturnsStatusBodyAndRetryAfter() throws Exception {
        AtomicReference<String> authorization = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/ok",
                exchange -> {
                    authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
                    exchange.getResponseHeaders().set("Retry-After", "0");
                    byte[] body = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, body.length);
                    try (OutputStream output = exchange.getResponseBody()) {
                        output.write(body);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        String origin = "http://127.0.0.1:" + server.getAddress().getPort();
        try (GoogleDriveHttpTransport transport = new GoogleDriveHttpTransport()) {
            Response response = transport.get(origin + "/ok", "fixture-token", 1024);
            Assertions.assertEquals(200, response.status);
            Assertions.assertEquals("Bearer fixture-token", authorization.get());
            Assertions.assertEquals(
                    "{\"ok\":true}", new String(response.body, StandardCharsets.UTF_8));
            Assertions.assertEquals("0", response.retryAfter);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void rejectsKnownContentLengthAboveLimitBeforeReading() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/large",
                exchange -> {
                    byte[] body = new byte[2048];
                    exchange.sendResponseHeaders(200, body.length);
                    try (OutputStream output = exchange.getResponseBody()) {
                        output.write(body);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        String origin = "http://127.0.0.1:" + server.getAddress().getPort();
        try (GoogleDriveHttpTransport transport = new GoogleDriveHttpTransport()) {
            Assertions.assertThrows(
                    GoogleDriveHttpTransport.SizeLimitException.class,
                    () -> transport.get(origin + "/large", "token", 1024));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void rejectsStreamedBodyAboveLimitWithoutContentLength() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/chunked",
                exchange -> {
                    exchange.sendResponseHeaders(200, 0);
                    try (OutputStream output = exchange.getResponseBody()) {
                        output.write(new byte[2048]);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        String origin = "http://127.0.0.1:" + server.getAddress().getPort();
        try (GoogleDriveHttpTransport transport = new GoogleDriveHttpTransport()) {
            Assertions.assertThrows(
                    GoogleDriveHttpTransport.SizeLimitException.class,
                    () -> transport.get(origin + "/chunked", "token", 1024));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void reportsTruncatedBodyAsTransportFailureForRetry() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/truncated",
                exchange -> {
                    exchange.sendResponseHeaders(200, 100);
                    try (OutputStream output = exchange.getResponseBody()) {
                        output.write("short".getBytes(StandardCharsets.UTF_8));
                        output.flush();
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        String origin = "http://127.0.0.1:" + server.getAddress().getPort();
        try (GoogleDriveHttpTransport transport = new GoogleDriveHttpTransport()) {
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> transport.get(origin + "/truncated", "token", 1024));
            Assertions.assertFalse(error instanceof GoogleDriveHttpTransport.SizeLimitException);
            Assertions.assertTrue(error.getMessage().startsWith("GoogleDrive: "));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void returnsErrorBodyAndRetryAfterEvenWhenFileLimitIsTiny() throws Exception {
        StringBuilder padding = new StringBuilder();
        for (int i = 0; i < 200; i++) {
            padding.append('x');
        }
        byte[] errorBody =
                ("{\"error\":{\"code\":429,\"message\":\"" + padding + "\"}}")
                        .getBytes(StandardCharsets.UTF_8);
        byte[] fileBody = new byte[24];
        java.util.concurrent.atomic.AtomicInteger hits =
                new java.util.concurrent.atomic.AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/download",
                exchange -> {
                    try {
                        if (hits.incrementAndGet() == 1) {
                            exchange.getResponseHeaders().set("Retry-After", "0");
                            exchange.getResponseHeaders().set("Content-Type", "application/json");
                            exchange.sendResponseHeaders(429, errorBody.length);
                            try (OutputStream output = exchange.getResponseBody()) {
                                output.write(errorBody);
                            }
                        } else {
                            exchange.sendResponseHeaders(200, fileBody.length);
                            try (OutputStream output = exchange.getResponseBody()) {
                                output.write(fileBody);
                            }
                        }
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        String origin = "http://127.0.0.1:" + server.getAddress().getPort();
        try (GoogleDriveHttpTransport transport = new GoogleDriveHttpTransport()) {
            Response first = transport.get(origin + "/download", "token", 24);
            Assertions.assertEquals(429, first.status);
            Assertions.assertEquals("0", first.retryAfter);
            Assertions.assertArrayEquals(errorBody, first.body);
            Response second = transport.get(origin + "/download", "token", 24);
            Assertions.assertEquals(200, second.status);
            Assertions.assertArrayEquals(fileBody, second.body);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void preservesErrorStatusAndRetryAfterWhenErrorBodyIsTruncated() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/truncated-error",
                exchange -> {
                    exchange.getResponseHeaders().set("Retry-After", "61");
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(429, 100);
                    try (OutputStream output = exchange.getResponseBody()) {
                        output.write("{\"error\":".getBytes(StandardCharsets.UTF_8));
                        output.flush();
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        String origin = "http://127.0.0.1:" + server.getAddress().getPort();
        try (GoogleDriveHttpTransport transport = new GoogleDriveHttpTransport()) {
            Response response = transport.get(origin + "/truncated-error", "token", 24);
            Assertions.assertEquals(429, response.status);
            Assertions.assertEquals("61", response.retryAfter);
        } finally {
            server.stop(0);
        }
    }
}
