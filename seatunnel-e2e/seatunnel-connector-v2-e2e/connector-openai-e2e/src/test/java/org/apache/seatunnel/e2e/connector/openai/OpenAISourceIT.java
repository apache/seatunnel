/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.e2e.connector.openai;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.TestContainer;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.mockserver.client.MockServerClient;
import org.mockserver.matchers.Times;
import org.mockserver.model.HttpRequest;
import org.mockserver.model.HttpResponse;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/**
 * E2E fixtures against a mock OpenAI API origin: no live credentials. The job's base_url points at
 * the mock server container's /v1 path, so the connector behaves exactly as against
 * api.openai.com/v1.
 */
public class OpenAISourceIT extends TestSuiteBase implements TestResource {
    private static final String API_KEY = "sk-000000000000000000000000000000000000000000000000";

    private GenericContainer<?> fixture;
    private MockServerClient client;

    @BeforeAll
    @Override
    public void startUp() {
        fixture =
                new GenericContainer<>(DockerImageName.parse("mockserver/mockserver:5.14.0"))
                        .withNetwork(NETWORK)
                        .withNetworkAliases("openai-fixture")
                        .withExposedPorts(1080)
                        .withEnv("MOCKSERVER_LOG_LEVEL", "WARN")
                        .waitingFor(Wait.forHttp("/").forStatusCode(404));
        fixture.start();
        client = new MockServerClient(fixture.getHost(), fixture.getMappedPort(1080));
    }

    @AfterAll
    @Override
    public void tearDown() {
        try {
            if (client != null) {
                client.close();
            }
        } finally {
            try {
                if (fixture != null) {
                    fixture.stop();
                }
            } finally {
                // Engine callbacks finish before this single-class module's fixture teardown.
                NETWORK.close();
            }
        }
    }

    private static HttpResponse jsonPage(String body) {
        return HttpResponse.response()
                .withHeader("Content-Type", "application/json")
                .withBody(body);
    }

    private static String fileRecord(String id, String filename) {
        return "{\"id\":\""
                + id
                + "\",\"object\":\"file\",\"bytes\":120000,\"created_at\":1677610602,"
                + "\"filename\":\""
                + filename
                + "\",\"purpose\":\"batch\",\"status\":\"processed\","
                + "\"status_details\":null}";
    }

    private static String vectorStoreRecord(String id, String name) {
        return "{\"id\":\""
                + id
                + "\",\"object\":\"vector_store\",\"created_at\":1698107661,\"name\":\""
                + name
                + "\",\"usage_bytes\":123456,"
                + "\"file_counts\":{\"in_progress\":0,\"completed\":100,\"failed\":0,"
                + "\"cancelled\":0,\"total\":100},"
                + "\"status\":\"completed\",\"expires_at\":null,\"last_active_at\":1698107661,"
                + "\"metadata\":{}}";
    }

    /** Ordinary paginated files read: one after cursor, then the last page. */
    @TestTemplate
    void readsPaginatedFilesListing(TestContainer container) throws Exception {
        client.reset();
        // Equal-priority expectations match oldest-first in MockServer 5.14.0; the two pages
        // here are distinguished by the after parameter and each is consumed once, so the
        // registration order is irrelevant to which body each request resolves to.
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath("/v1/files")
                                .withQueryStringParameter("after", "file-abc2"),
                        Times.once())
                .respond(
                        jsonPage(
                                "{\"object\":\"list\",\"data\":["
                                        + fileRecord("file-abc3", "c.jsonl")
                                        + "],\"first_id\":\"file-abc3\","
                                        + "\"last_id\":\"file-abc3\",\"has_more\":false}"));
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath("/v1/files")
                                .withHeader("Authorization", "Bearer " + API_KEY),
                        Times.once())
                .respond(
                        jsonPage(
                                "{\"object\":\"list\",\"data\":["
                                        + fileRecord("file-abc1", "a.jsonl")
                                        + ","
                                        + fileRecord("file-abc2", "b.jsonl")
                                        + "],\"first_id\":\"file-abc1\","
                                        + "\"last_id\":\"file-abc2\",\"has_more\":true}"));

        Container.ExecResult execResult =
                container.executeJob("/openai/openai_files_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    /** A vector_stores read over the mock origin: one store, the Bearer header proven. */
    @TestTemplate
    void readsVectorStoresListing(TestContainer container) throws Exception {
        client.reset();
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath("/v1/vector_stores")
                                .withHeader("Authorization", "Bearer " + API_KEY),
                        Times.once())
                .respond(
                        jsonPage(
                                "{\"object\":\"list\",\"data\":["
                                        + vectorStoreRecord("vs_fixture1", "store-fixture")
                                        + "],\"first_id\":\"vs_fixture1\","
                                        + "\"last_id\":\"vs_fixture1\",\"has_more\":false}"));

        Container.ExecResult execResult =
                container.executeJob("/openai/openai_vector_stores_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    /** One injected 429 with Retry-After, then the page succeeds: the listing is never skipped. */
    @TestTemplate
    void retries429AndFinishesTheListing(TestContainer container) throws Exception {
        client.reset();
        client.when(HttpRequest.request().withMethod("GET").withPath("/v1/files"), Times.once())
                .respond(
                        HttpResponse.response()
                                .withStatusCode(429)
                                .withHeader("Retry-After", "1")
                                .withBody(
                                        "{\"error\":{\"message\":\"rate limit exceeded\","
                                                + "\"type\":\"requests\",\"code\":"
                                                + "\"rate_limit_exceeded\"}}"));
        client.when(HttpRequest.request().withMethod("GET").withPath("/v1/files"), Times.once())
                .respond(
                        jsonPage(
                                "{\"object\":\"list\",\"data\":["
                                        + fileRecord("file-abc4", "d.jsonl")
                                        + "],\"first_id\":\"file-abc4\","
                                        + "\"last_id\":\"file-abc4\",\"has_more\":false}"));

        Container.ExecResult execResult =
                container.executeJob("/openai/openai_files_retry_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }
}
