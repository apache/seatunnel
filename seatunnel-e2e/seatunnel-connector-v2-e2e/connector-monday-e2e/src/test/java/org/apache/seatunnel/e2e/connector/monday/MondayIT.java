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

package org.apache.seatunnel.e2e.connector.monday;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.seatunnel.SeaTunnelContainer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockserver.client.MockServerClient;
import org.mockserver.configuration.ConfigurationProperties;
import org.mockserver.matchers.MatchType;
import org.mockserver.matchers.Times;
import org.mockserver.model.HttpRequest;
import org.mockserver.model.HttpResponse;
import org.mockserver.model.JsonBody;
import org.mockserver.verify.VerificationTimes;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

class MondayIT extends TestSuiteBase {
    private static final String HOST = "api.monday.com";
    private static final String TRUSTSTORE = "/tmp/monday-test.p12";
    private static final String PASSWORD = "fixture-only";

    @Test
    void retriesOnlyTheRateLimitedPage() throws Exception {
        // Keep the production endpoint and scope its HTTPS fixture to the test network.
        try (GenericContainer<?> fixture =
                new GenericContainer<>(DockerImageName.parse("mockserver/mockserver:5.14.0"))
                        .withNetwork(NETWORK)
                        .withNetworkAliases(HOST)
                        .withCommand("-serverPort", "443")
                        .withExposedPorts(443)
                        .withEnv("MOCKSERVER_SSL_SUBJECT_ALTERNATIVE_NAME_DOMAINS", HOST)
                        .withEnv("MOCKSERVER_ATTEMPT_TO_PROXY_IF_NO_MATCHING_EXPECTATION", "false")
                        .withEnv("MOCKSERVER_LOG_LEVEL", "WARN")
                        .waitingFor(Wait.forHttp("/").forStatusCode(404))) {
            fixture.start();
            try (MockServerClient client =
                    new MockServerClient(fixture.getHost(), fixture.getMappedPort(443))) {
                String cursor = "next+/==";
                HttpRequest first = request(null);
                HttpRequest next = request(cursor);
                client.when(first).respond(page(true, cursor, 1, 2));
                client.when(next, Times.once()).respond(json(429, "{\"retry_in_seconds\":1}"));
                client.when(next).respond(page(false, null, 3));

                SeaTunnelContainer engine = engine();
                try {
                    engine.startUp();
                    Container.ExecResult result =
                            engine.executeJob("/monday_source_to_assert.conf");
                    Assertions.assertEquals(
                            0, result.getExitCode(), result.getStdout() + result.getStderr());
                    client.verify(first, next, next);
                    client.verify(
                            HttpRequest.request().withPath("/v2"), VerificationTimes.exactly(3));
                    assertItems(engine.getServerLogs());
                } finally {
                    engine.tearDown();
                }
            }
        }
    }

    private static void assertItems(String logs) {
        String marker = "SeaTunnelRow#kind=INSERT : ";
        List<String> rows =
                logs.lines()
                        .filter(line -> line.contains(marker))
                        .map(line -> line.substring(line.indexOf(marker) + marker.length()))
                        .collect(Collectors.toList());
        // Console renders a null timestamp as an empty field. The Assert sink checks the null.
        String columns = "[{\"id\":\"status\",\"text\":\"OK\",\"value\":null}]";
        Assertions.assertEquals(
                Arrays.asList(
                        "42, 1, Task 1, , " + columns,
                        "42, 2, Task 2, , " + columns,
                        "42, 3, Task 3, , " + columns),
                rows);
    }

    private static HttpRequest request(String cursor) {
        ObjectNode body = JsonUtils.createObjectNode();
        ObjectNode variables = body.putObject("variables").put("limit", 2);
        if (cursor == null) {
            variables.put("board", "42");
        } else {
            variables.put("cursor", cursor);
        }
        return HttpRequest.request()
                .withSecure(true)
                .withMethod("POST")
                .withPath("/v2")
                .withHeader("Authorization", "monday-test-token")
                .withHeader("API-Version", "2026-10")
                .withBody(JsonBody.json(body.toString(), MatchType.ONLY_MATCHING_FIELDS));
    }

    private static HttpResponse page(boolean first, String cursor, int... ids) {
        ObjectNode body = JsonUtils.createObjectNode();
        ObjectNode data = body.putObject("data");
        ObjectNode page =
                first
                        ? data.putArray("boards")
                                .addObject()
                                .put("id", "42")
                                .putObject("items_page")
                        : data.putObject("next_items_page");
        ArrayNode items = page.put("cursor", cursor).putArray("items");
        for (int id : ids) {
            items.addObject()
                    .put("id", Integer.toString(id))
                    .put("name", "Task " + id)
                    .putNull("updated_at")
                    .putArray("column_values")
                    .addObject()
                    .put("id", "status")
                    .put("text", "OK")
                    .putNull("value");
        }
        return json(200, body.toString());
    }

    private static HttpResponse json(int status, String body) {
        return HttpResponse.response()
                .withStatusCode(status)
                .withHeader("Content-Type", "application/json")
                .withBody(body);
    }

    private static SeaTunnelContainer engine() throws Exception {
        // Trust only MockServer's test CA in this engine. Leave the host JVM unchanged.
        KeyStore trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        try (InputStream ca =
                MondayIT.class
                        .getClassLoader()
                        .getResourceAsStream(
                                ConfigurationProperties.certificateAuthorityCertificate())) {
            trust.setCertificateEntry(
                    "mockserver", CertificateFactory.getInstance("X.509").generateCertificate(ca));
        }
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        trust.store(bytes, PASSWORD.toCharArray());
        return new SeaTunnelContainer() {
            @Override
            protected String getJavaToolOptions() {
                return "-Djavax.net.ssl.trustStore="
                        + TRUSTSTORE
                        + " -Djavax.net.ssl.trustStorePassword="
                        + PASSWORD;
            }

            @Override
            protected void executeExtraCommands(GenericContainer<?> runtime) {
                runtime.withCopyToContainer(Transferable.of(bytes.toByteArray()), TRUSTSTORE);
            }
        };
    }
}
