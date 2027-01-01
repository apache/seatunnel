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

package org.apache.seatunnel.e2e.connector.freshdesk;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.Container;

import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FreshdeskIT extends TestSuiteBase implements TestResource {
    private HttpServer server;
    private final AtomicInteger requests = new AtomicInteger();

    @BeforeAll
    @Override
    public void startUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress(0), 0);
        Testcontainers.exposeHostPorts(server.getAddress().getPort());
        server.createContext(
                "/api/v2/tickets",
                exchange -> {
                    int request = requests.incrementAndGet();
                    String auth =
                            "Basic "
                                    + Base64.getEncoder()
                                            .encodeToString(
                                                    "fixture-key:X"
                                                            .getBytes(StandardCharsets.UTF_8));
                    int expectedPage = request <= 2 ? 1 : 2;
                    String expectedQuery =
                            "updated_since=2026-01-01T00%3A00%3A00Z&per_page=1&page="
                                    + expectedPage;
                    int status;
                    String body;
                    if (!"GET".equals(exchange.getRequestMethod())
                            || !auth.equals(exchange.getRequestHeaders().getFirst("Authorization"))
                            || !expectedQuery.equals(exchange.getRequestURI().getRawQuery())
                            || request > 3) {
                        status = 400;
                        body = "{}";
                    } else if (request == 1) {
                        status = 429;
                        exchange.getResponseHeaders().set("Retry-After", "0");
                        body = "{}";
                    } else {
                        status = 200;
                        if (expectedPage == 1) {
                            exchange.getResponseHeaders()
                                    .set(
                                            "Link",
                                            "< http://host.testcontainers.internal:"
                                                    + server.getAddress().getPort()
                                                    + "/api/v2/tickets?page=2>; rel=\"next\"");
                        }
                        int id = expectedPage == 1 ? 101 : 202;
                        body =
                                "[{\"id\":"
                                        + id
                                        + ",\"status\":2,\"updated_at\":\"2026-01-02T03:04:05Z\"}]";
                    }
                    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(status, bytes.length);
                    try (OutputStream output = exchange.getResponseBody()) {
                        output.write(bytes);
                    }
                });
        server.start();
    }

    @BeforeEach
    void resetRequestCount() {
        requests.set(0);
    }

    @AfterAll
    @Override
    public void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    @TestTemplate
    void readsTicketsToAssert(TestContainer container) throws Exception {
        Container.ExecResult result =
                container.executeJob(
                        "/freshdesk_source_to_assert.conf",
                        Collections.singletonList(
                                "freshdesk.test.port=" + server.getAddress().getPort()));
        assertEquals(0, result.getExitCode(), result.getStderr());
        if (container.identifier().getEngineType() == EngineType.SEATUNNEL) {
            String logs = result.getStdout() + "\n" + result.getStderr();
            assertTrue(
                    Pattern.compile("Job \\([0-9]+\\) end with state FINISHED")
                            .matcher(logs)
                            .find(),
                    logs);
        }
        assertEquals(3, requests.get());
    }
}
