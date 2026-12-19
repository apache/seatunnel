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

package org.apache.seatunnel.e2e.connector.twilio;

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
 * E2E fixtures against a mock Twilio origin: no live credentials. The job's base_url points at the
 * mock server container, so the connector behaves exactly as against api.twilio.com.
 */
public class TwilioSourceIT extends TestSuiteBase implements TestResource {
    private static final String SID = "AC00000000000000000000000000000000";
    private static final String MESSAGES_PATH = "/2010-04-01/Accounts/" + SID + "/Messages.json";
    private static final String CALLS_PATH = "/2010-04-01/Accounts/" + SID + "/Calls.json";

    private GenericContainer<?> fixture;
    private MockServerClient client;

    @BeforeAll
    @Override
    public void startUp() {
        fixture =
                new GenericContainer<>(DockerImageName.parse("mockserver/mockserver:5.14.0"))
                        .withNetwork(NETWORK)
                        .withNetworkAliases("twilio-fixture")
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

    private static String message(String sid, String body) {
        return "{\"sid\":\""
                + sid
                + "\",\"account_sid\":\""
                + SID
                + "\",\"messaging_service_sid\":null"
                + ",\"date_created\":\"Mon, 01 Jan 2024 00:00:00 +0000\",\"date_sent\":\"Mon, 01 Jan 2024 00:00:01 +0000\""
                + ",\"date_updated\":\"Mon, 01 Jan 2024 00:00:02 +0000\",\"from\":\"+15550001\",\"to\":\"+15550002\""
                + ",\"body\":\""
                + body
                + "\",\"num_segments\":\"1\",\"num_media\":\"0\",\"direction\":\"outbound-api\",\"status\":\"sent\""
                + ",\"error_code\":null,\"error_message\":null,\"price\":\"-0.00750\",\"price_unit\":\"USD\""
                + ",\"api_version\":\"2010-04-01\",\"subresource_uris\":\"{}\",\"uri\":\"/2010-04-01/Accounts/"
                + SID
                + "/Messages/"
                + sid
                + ".json\"}";
    }

    /**
     * Ordinary paginated messages read: the first page carries one page token, the second is last.
     */
    @TestTemplate
    void readsPaginatedMessagesWindow(TestContainer container) throws Exception {
        client.reset();
        // Registered later-first: mockserver prefers the newest matching expectation, so the
        // PageToken request resolves to the page-two body and the plain request to page one.
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath(MESSAGES_PATH)
                                .withQueryStringParameter("PageToken", "PAM2"),
                        Times.once())
                .respond(
                        jsonPage(
                                "{\"messages\":["
                                        + message("SM3", "third")
                                        + "],\"next_page_uri\":null}"));
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath(MESSAGES_PATH)
                                .withQueryStringParameter("PageSize", "2"),
                        Times.once())
                .respond(
                        jsonPage(
                                "{\"messages\":["
                                        + message("SM1", "first")
                                        + ","
                                        + message("SM2", "second")
                                        + "],\"next_page_uri\":\"/2010-04-01/Accounts/"
                                        + SID
                                        + "/Messages.json?Page=1&PageToken=PAM2\"}"));

        Container.ExecResult execResult =
                container.executeJob("/twilio/twilio_messages_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    /** An empty calls window: zero rows, and the mock's Authorization header proves Basic auth. */
    @TestTemplate
    void readsEmptyCallsWindow(TestContainer container) throws Exception {
        client.reset();
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath(CALLS_PATH)
                                .withQueryStringParameter("PageSize", "2"),
                        Times.once())
                .respond(jsonPage("{\"calls\":[],\"next_page_uri\":null}"));

        Container.ExecResult execResult =
                container.executeJob("/twilio/twilio_calls_empty_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    /** One injected 429 with Retry-After, then the page succeeds: the window is never skipped. */
    @TestTemplate
    void retries429AndFinishesTheWindow(TestContainer container) throws Exception {
        client.reset();
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath(MESSAGES_PATH)
                                .withQueryStringParameter("PageSize", "2"),
                        Times.once())
                .respond(
                        HttpResponse.response().withStatusCode(429).withHeader("Retry-After", "1"));
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath(MESSAGES_PATH)
                                .withQueryStringParameter("PageSize", "2"),
                        Times.once())
                .respond(
                        jsonPage(
                                "{\"messages\":["
                                        + message("SM4", "after-throttle")
                                        + "],\"next_page_uri\":null}"));

        Container.ExecResult execResult =
                container.executeJob("/twilio/twilio_messages_retry_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }
}
