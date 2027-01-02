/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.e2e.connector.pipedrive;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.Container;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

class PipedriveIT extends TestSuiteBase implements TestResource {
    private static final String FIRST_CURSOR = "opaque+/= &?\uD840\uDC00";
    private static final String LAST_CURSOR = "last-page";
    private HttpServer server;
    private final AtomicInteger requests = new AtomicInteger();
    private final AtomicReference<String> invalidRequest = new AtomicReference<>();

    @BeforeAll
    @Override
    public void startUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress(0), 0);
        server.createContext("/api/v2/deals", this::respond);
        server.start();
        Testcontainers.exposeHostPorts(server.getAddress().getPort());
    }

    private void respond(HttpExchange exchange) throws IOException {
        try {
            int request = requests.incrementAndGet();
            Map<String, String> expected = new HashMap<>();
            expected.put("limit", "2");
            expected.put("sort_by", "id");
            expected.put("sort_direction", "asc");
            expected.put("updated_since", "2026-01-01T01:00:00+01:00");
            expected.put("updated_until", "2026-02-01T00:00:00Z");
            if (request > 3) {
                expected.put("cursor", request <= 5 ? FIRST_CURSOR : LAST_CURSOR);
            }
            if (!"GET".equals(exchange.getRequestMethod())
                    || !"fixture-token".equals(exchange.getRequestHeaders().getFirst("x-api-token"))
                    || !"/api/v2/deals".equals(exchange.getRequestURI().getPath())
                    || !expected.equals(query(exchange))
                    || request > 6) {
                invalidRequest.compareAndSet(
                        null, "Unexpected request method, token, filters or cursor");
                exchange.sendResponseHeaders(400, -1);
                return;
            }
            if (request <= 2 || request == 4) {
                exchange.getResponseHeaders().set("Retry-After", "0");
                exchange.sendResponseHeaders(request == 2 ? 503 : 429, -1);
                return;
            }
            String body;
            if (request == 3) {
                body = page("\"" + FIRST_CURSOR + "\"", deal(1) + "," + deal(2));
            } else if (request == 5) {
                body = page("\"" + LAST_CURSOR + "\"", "");
            } else {
                body = page("null", deal(3) + "," + deal(4));
            }
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        } finally {
            exchange.close();
        }
    }

    private static Map<String, String> query(HttpExchange exchange) {
        Map<String, String> result = new HashMap<>();
        String query = exchange.getRequestURI().getRawQuery();
        if (query != null) {
            for (String parameter : query.split("&")) {
                String[] pair = parameter.split("=", 2);
                String name = URLDecoder.decode(pair[0], StandardCharsets.UTF_8);
                String value =
                        pair.length == 2 ? URLDecoder.decode(pair[1], StandardCharsets.UTF_8) : "";
                if (result.put(name, value) != null) {
                    return Collections.emptyMap();
                }
            }
        }
        return result;
    }

    private static String deal(int id) {
        return "{\"id\":"
                + id
                + ",\"title\":\"Deal\",\"value\":123.45,\"currency\":\"USD\",\"status\":\"open\"}";
    }

    private static String page(String cursor, String deals) {
        return "{\"success\":true,\"data\":["
                + deals
                + "],\"additional_data\":{\"next_cursor\":"
                + cursor
                + "}}";
    }

    @BeforeEach
    void reset() {
        requests.set(0);
        invalidRequest.set(null);
    }

    @AfterAll
    @Override
    public void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    @TestTemplate
    void dealsToAssert(TestContainer container) throws Exception {
        Container.ExecResult result =
                container.executeJob(
                        "/pipedrive_source_to_assert.conf",
                        Collections.singletonList(
                                "pipedrive.test.port=" + server.getAddress().getPort()));
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        if (container.identifier().getEngineType() == EngineType.SEATUNNEL) {
            String logs = result.getStdout() + "\n" + result.getStderr();
            Assertions.assertTrue(
                    Pattern.compile("Job \\([0-9]+\\) end with state FINISHED")
                            .matcher(logs)
                            .find(),
                    logs);
            Assertions.assertFalse(
                    Pattern.compile("Job \\([0-9]+\\) end with state FAILED|jobStatus=FAILED")
                            .matcher(logs)
                            .find(),
                    logs);
        }
        Assertions.assertNull(invalidRequest.get());
        Assertions.assertEquals(
                6,
                requests.get(),
                "Three retries across two pages, empty middle page and full final page");
    }
}
