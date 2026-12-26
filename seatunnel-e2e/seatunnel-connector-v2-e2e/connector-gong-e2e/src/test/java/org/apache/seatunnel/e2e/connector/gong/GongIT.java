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

package org.apache.seatunnel.e2e.connector.gong;

import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.Container;
import org.testcontainers.utility.MountableFile;

import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Executors;

public class GongIT extends TestSuiteBase {

    private static final int GATEWAY_PORT = 18080;
    private static final List<String> REQUESTS = Collections.synchronizedList(new ArrayList<>());
    private static final List<String> AUTHORIZATIONS =
            Collections.synchronizedList(new ArrayList<>());
    private static final HttpServer SERVER = startServer();

    static {
        Testcontainers.exposeHostPorts(SERVER.getAddress().getPort());
    }

    /**
     * Gong only allows plain HTTP for loopback base URLs, so the fixture gateway runs inside the
     * SeaTunnel container and forwards localhost traffic to the mock server on the test host.
     */
    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container -> {
                String classPath =
                        "/org/apache/seatunnel/e2e/connector/gong/GongFixtureGateway.class";
                container.copyFileToContainer(
                        MountableFile.forClasspathResource(classPath),
                        "/tmp/gong-fixture" + classPath);
                Container.ExecResult started =
                        container.execInContainer(
                                "sh",
                                "-c",
                                "nohup java -cp /tmp/gong-fixture"
                                        + " org.apache.seatunnel.e2e.connector.gong.GongFixtureGateway "
                                        + GATEWAY_PORT
                                        + " host.testcontainers.internal "
                                        + SERVER.getAddress().getPort()
                                        + " > /tmp/gong-fixture.log 2>&1 &");
                Assertions.assertEquals(0, started.getExitCode(), started.getStderr());
                long deadline = System.currentTimeMillis() + 30000;
                String log = "";
                while (System.currentTimeMillis() < deadline) {
                    Container.ExecResult result =
                            container.execInContainer("sh", "-c", "cat /tmp/gong-fixture.log");
                    log = result.getStdout() + result.getStderr();
                    if (log.contains("Gong fixture gateway listening")) {
                        return;
                    }
                    Thread.sleep(500);
                }
                Assertions.fail("Gong fixture gateway did not start: " + log);
            };

    @AfterAll
    public static void tearDown() {
        SERVER.stop(0);
    }

    @TestTemplate
    public void testGongSourceToAssert(TestContainer container) throws Exception {
        REQUESTS.clear();
        AUTHORIZATIONS.clear();
        Container.ExecResult execResult = container.executeJob("/gong_source_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
        assertRequestHistory();

        // The total-count job above cannot prove record identity: three copies of one
        // non-null row would pass it. Run one exact-record job per fixture call so the
        // Assert sink verifies each expected id/title pair exactly once.
        String[][] expectedCalls = {
            {"call-1", "First call"}, {"call-2", "Second call"}, {"call-3", "Third call"}
        };
        for (String[] expectedCall : expectedCalls) {
            REQUESTS.clear();
            AUTHORIZATIONS.clear();
            Container.ExecResult exactResult =
                    container.executeJob(
                            "/gong_source_exact_record_to_assert.conf",
                            Arrays.asList(
                                    "expected_id=" + expectedCall[0],
                                    "expected_title='" + expectedCall[1] + "'"));
            Assertions.assertEquals(0, exactResult.getExitCode(), exactResult.getStderr());
            assertRequestHistory();
        }
    }

    private static void assertRequestHistory() {
        Assertions.assertEquals(2, REQUESTS.size(), REQUESTS.toString());
        Assertions.assertTrue(REQUESTS.get(0).contains("fromDateTime="), REQUESTS.get(0));
        Assertions.assertTrue(REQUESTS.get(0).contains("toDateTime="), REQUESTS.get(0));
        Assertions.assertTrue(REQUESTS.get(1).contains("cursor=page-2"), REQUESTS.get(1));
        String expectedAuthorization =
                "Basic "
                        + Base64.getEncoder()
                                .encodeToString(
                                        "test-access-key:test-access-key-secret"
                                                .getBytes(StandardCharsets.UTF_8));
        Assertions.assertEquals(
                Collections.nCopies(2, expectedAuthorization), new ArrayList<>(AUTHORIZATIONS));
    }

    private static HttpServer startServer() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext(
                    "/v2/calls",
                    exchange -> {
                        String query = exchange.getRequestURI().getRawQuery();
                        REQUESTS.add(query == null ? "" : query);
                        AUTHORIZATIONS.add(exchange.getRequestHeaders().getFirst("Authorization"));
                        String body =
                                query != null && query.contains("cursor=page-2")
                                        ? page(callJson("call-3", "Third call"), null)
                                        : page(
                                                callJson("call-1", "First call")
                                                        + ","
                                                        + callJson("call-2", "Second call"),
                                                "page-2");
                        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
                        exchange.getResponseHeaders().set("Content-Type", "application/json");
                        exchange.sendResponseHeaders(200, bytes.length);
                        try (OutputStream output = exchange.getResponseBody()) {
                            output.write(bytes);
                        }
                    });
            server.setExecutor(Executors.newCachedThreadPool());
            server.start();
            return server;
        } catch (IOException e) {
            throw new IllegalStateException("Failed to start Gong mock server", e);
        }
    }

    private static String page(String calls, String cursor) {
        String records =
                cursor == null
                        ? "\"records\":{\"totalRecords\":3}"
                        : "\"records\":{\"totalRecords\":3,\"cursor\":\"" + cursor + "\"}";
        return "{\"requestId\":\"request-1\"," + records + ",\"calls\":[" + calls + "]}";
    }

    private static String callJson(String id, String title) {
        return "{\"id\":\""
                + id
                + "\",\"url\":\"https://example.com/calls/"
                + id
                + "\",\"title\":\""
                + title
                + "\",\"scheduled\":\"2026-12-24T10:00:00Z\""
                + ",\"started\":\"2026-12-24T10:01:00Z\",\"duration\":1800"
                + ",\"primaryUserId\":\"user-1\",\"direction\":\"Outbound\""
                + ",\"system\":\"Zoom\",\"scope\":\"External\""
                + ",\"media\":\"Video\",\"language\":\"eng\"}";
    }
}
