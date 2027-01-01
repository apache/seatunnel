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

package org.apache.seatunnel.e2e.connector.sendgrid;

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
 * E2E fixtures against a mock SendGrid origin: no live credentials. The job's base_url points at
 * the mock server container, so the connector behaves exactly as against api.sendgrid.com.
 */
public class SendGridSourceIT extends TestSuiteBase implements TestResource {
    private static final String API_KEY =
            "SG.0000000000000000000000.0000000000000000000000000000000000000000000";
    private static final String BOUNCES_PATH = "/v3/suppression/bounces";
    private static final String SPAM_REPORTS_PATH = "/v3/suppression/spam_reports";

    private GenericContainer<?> fixture;
    private MockServerClient client;

    @BeforeAll
    @Override
    public void startUp() {
        fixture =
                new GenericContainer<>(DockerImageName.parse("mockserver/mockserver:5.14.0"))
                        .withNetwork(NETWORK)
                        .withNetworkAliases("sendgrid-fixture")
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

    private static String bounce(String email, long created) {
        return "{\"created\":"
                + created
                + ",\"email\":\""
                + email
                + "\",\"reason\":\"550 user unknown\",\"status\":\"5.1.1\"}";
    }

    /** Ordinary paginated bounces read: one full page, then a short page ends the window. */
    @TestTemplate
    void readsPaginatedBouncesWindow(TestContainer container) throws Exception {
        client.reset();
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath(BOUNCES_PATH)
                                .withQueryStringParameter("offset", "2"),
                        Times.once())
                .respond(jsonPage("[" + bounce("c@example.com", 1704067202) + "]"));
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath(BOUNCES_PATH)
                                .withQueryStringParameter("offset", "0"),
                        Times.once())
                .respond(
                        jsonPage(
                                "["
                                        + bounce("a@example.com", 1704067200)
                                        + ","
                                        + bounce("b@example.com", 1704067201)
                                        + "]"));

        Container.ExecResult execResult =
                container.executeJob("/sendgrid/sendgrid_bounces_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    /** An empty spam_reports window: zero rows, and the mock proves the Bearer header was sent. */
    @TestTemplate
    void readsEmptySpamReportsWindow(TestContainer container) throws Exception {
        client.reset();
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath(SPAM_REPORTS_PATH)
                                .withQueryStringParameter("offset", "0")
                                .withHeader("Authorization", "Bearer " + API_KEY),
                        Times.once())
                .respond(jsonPage("[]"));

        Container.ExecResult execResult =
                container.executeJob("/sendgrid/sendgrid_spam_reports_empty_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    /** One injected 429 with Retry-After, then the page succeeds: the window is never skipped. */
    @TestTemplate
    void retries429AndFinishesTheWindow(TestContainer container) throws Exception {
        client.reset();
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath(BOUNCES_PATH)
                                .withQueryStringParameter("offset", "0"),
                        Times.once())
                .respond(
                        HttpResponse.response()
                                .withStatusCode(429)
                                .withHeader("Retry-After", "1")
                                .withBody("{\"errors\":[{\"message\":\"rate limit exceeded\"}]}"));
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath(BOUNCES_PATH)
                                .withQueryStringParameter("offset", "0"),
                        Times.once())
                .respond(jsonPage("[" + bounce("d@example.com", 1704067203) + "]"));

        Container.ExecResult execResult =
                container.executeJob("/sendgrid/sendgrid_bounces_retry_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }
}
