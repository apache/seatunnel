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

package org.apache.seatunnel.e2e.connector.datahub;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.container.TestContainerId;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.Container;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Exercises a bounded source against the same JSON operations sent by the provider SDK.
 *
 * <p>The fixture runs without a cloud account and checks both complete and incomplete ranges.
 */
public class DatahubIT extends TestSuiteBase implements TestResource {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private HttpServer fixture;

    @BeforeAll
    @Override
    public void startUp() throws IOException {
        fixture = HttpServer.create(new InetSocketAddress(0), 0);
        Testcontainers.exposeHostPorts(fixture.getAddress().getPort());
        fixture.createContext("/projects/testproject/topics/testtopic", this::serve);
        fixture.start();
    }

    @AfterAll
    @Override
    public void tearDown() {
        fixture.stop(0);
    }

    @TestTemplate
    public void readsTheRequestedRange(TestContainer container) throws Exception {
        Assumptions.assumeTrue(container.identifier() == TestContainerId.SEATUNNEL);
        String jobId = Long.toString(System.currentTimeMillis());
        Container.ExecResult result = runSource(container, jobId, 12);
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        Assertions.assertEquals("FINISHED", container.getJobStatus(jobId));
        String logs = container.getServerLogs();
        Assertions.assertTrue(logs.contains("fixture-first, 1969-12-31T23:59:59.999999"));
        Assertions.assertTrue(logs.contains("fixture-second, 1970-01-01T00:00:00.000001"));
    }

    @TestTemplate
    public void failsWhenTheRangeCannotBeCompleted(TestContainer container) throws Exception {
        Assumptions.assumeTrue(container.identifier() == TestContainerId.SEATUNNEL);
        String jobId = Long.toString(System.currentTimeMillis());
        Container.ExecResult result = runSource(container, jobId, 13);
        Assertions.assertNotEquals(0, result.getExitCode());
        Assertions.assertTrue(
                (result.getStdout() + result.getStderr())
                        .contains("received an incomplete or invalid page"));
    }

    private Container.ExecResult runSource(TestContainer container, String jobId, int end)
            throws IOException, InterruptedException {
        return container.executeJob(
                "/datahub_source_to_console.conf",
                jobId,
                "datahub.fixture.port=" + fixture.getAddress().getPort(),
                "datahub.fixture.end=" + end);
    }

    /**
     * Serves Topic, Cursor and GetRecords responses matching the SDK JSON protocol.
     *
     * <p>Returning an empty final page lets the job prove that incomplete ranges fail before
     * success.
     */
    private void serve(HttpExchange exchange) throws IOException {
        try {
            String body;
            if ("GET".equals(exchange.getRequestMethod())) {
                String schema =
                        "{\"fields\":[{\"name\":\"observed_at\",\"type\":\"TIMESTAMP\"},"
                                + "{\"name\":\"message\",\"type\":\"STRING\"}]}";
                body =
                        MAPPER.writeValueAsString(
                                Map.of("RecordType", "TUPLE", "RecordSchema", schema));
            } else {
                JsonNode request = MAPPER.readTree(exchange.getRequestBody());
                if ("cursor".equals(request.path("Action").asText())) {
                    body = "{\"Cursor\":\"page-a\",\"Sequence\":10}";
                } else {
                    String cursor = request.path("Cursor").asText();
                    if ("page-a".equals(cursor)) {
                        body =
                                "{\"NextCursor\":\"page-b\",\"RecordCount\":1,\"StartSeq\":10,"
                                        + "\"Records\":[{\"Data\":[\"-1\",\"fixture-first\"]}]}";
                    } else if ("page-b".equals(cursor)) {
                        body =
                                "{\"NextCursor\":\"page-c\",\"RecordCount\":1,\"StartSeq\":11,"
                                        + "\"Records\":[{\"Data\":[\"1\",\"fixture-second\"]}]}";
                    } else {
                        body =
                                "{\"NextCursor\":\"page-c\",\"RecordCount\":0,\"StartSeq\":12,\"Records\":[]}";
                    }
                }
            }
            byte[] response = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(response);
            }
        } finally {
            exchange.close();
        }
    }

    @Disabled("Requires an existing DataHub account")
    @TestTemplate
    public void testDatahub(TestContainer container) throws IOException, InterruptedException {
        Container.ExecResult execResult = container.executeJob("/fakesource_to_datahub.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
    }

    @Disabled("Requires an existing DataHub account")
    @TestTemplate
    public void testDatahubMulti(TestContainer container) throws IOException, InterruptedException {
        Container.ExecResult execResult = container.executeJob("/fakesource_to_multi_datahub.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
    }
}
