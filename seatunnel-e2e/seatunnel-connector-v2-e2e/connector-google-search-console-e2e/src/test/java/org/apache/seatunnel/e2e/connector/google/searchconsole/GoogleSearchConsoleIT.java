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

package org.apache.seatunnel.e2e.connector.google.searchconsole;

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
import org.mockserver.model.JsonBody;
import org.mockserver.verify.VerificationTimes;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

public class GoogleSearchConsoleIT extends TestSuiteBase implements TestResource {
    private GenericContainer<?> fixture;
    private MockServerClient client;

    @BeforeAll
    @Override
    public void startUp() {
        fixture =
                new GenericContainer<>(DockerImageName.parse("mockserver/mockserver:5.14.0"))
                        .withNetwork(NETWORK)
                        .withNetworkAliases("gsc-fixture")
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

    /**
     * Window one is throttled once, then answered with a full page followed by a short page. Window
     * two is answered with two full pages and a short page. Short pages terminate their windows, so
     * the whole report ends after eight rows without further requests.
     */
    @TestTemplate
    void readsWindowedPaginatedReport(TestContainer container) throws Exception {
        client.reset();
        // The connector URL-encodes the site into the request path; matching on the request
        // body keeps every expectation independent of that path encoding.
        HttpRequest windowOneFirst = query("2024-01-01", "2024-01-02", "0");
        HttpRequest windowOneNext = query("2024-01-01", "2024-01-02", "2");
        HttpRequest windowTwoFirst = query("2024-01-03", "2024-01-04", "0");
        HttpRequest windowTwoNext = query("2024-01-03", "2024-01-04", "2");
        HttpRequest windowTwoLast = query("2024-01-03", "2024-01-04", "4");

        client.when(windowOneFirst, Times.once())
                .respond(
                        HttpResponse.response().withStatusCode(429).withHeader("Retry-After", "1"));
        client.when(windowOneFirst, Times.once())
                .respond(
                        HttpResponse.response()
                                .withHeader("Content-Type", "application/json")
                                .withBody(page("2024-01-01", "a", "b")));
        client.when(windowOneNext, Times.once())
                .respond(
                        HttpResponse.response()
                                .withHeader("Content-Type", "application/json")
                                .withBody(page("2024-01-02", "c")));
        client.when(windowTwoFirst, Times.once())
                .respond(
                        HttpResponse.response()
                                .withHeader("Content-Type", "application/json")
                                .withBody(page("2024-01-03", "d", "e")));
        client.when(windowTwoNext, Times.once())
                .respond(
                        HttpResponse.response()
                                .withHeader("Content-Type", "application/json")
                                .withBody(page("2024-01-04", "f", "g")));
        client.when(windowTwoLast, Times.once())
                .respond(
                        HttpResponse.response()
                                .withHeader("Content-Type", "application/json")
                                .withBody(page("2024-01-04", "h")));

        Container.ExecResult result = container.executeJob("/google_search_console_to_assert.conf");
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());

        client.verify(windowOneFirst, VerificationTimes.exactly(2));
        client.verify(windowOneNext, VerificationTimes.exactly(1));
        client.verify(windowTwoFirst, VerificationTimes.exactly(1));
        client.verify(windowTwoNext, VerificationTimes.exactly(1));
        client.verify(windowTwoLast, VerificationTimes.exactly(1));
    }

    /** The windowed searchAnalytics request the connector always sends for this job. */
    private HttpRequest query(String startDate, String endDate, String startRow) {
        return HttpRequest.request()
                .withMethod("POST")
                .withBody(
                        JsonBody.json(
                                "{\"startDate\":\""
                                        + startDate
                                        + "\",\"endDate\":\""
                                        + endDate
                                        + "\",\"dimensions\":[\"date\",\"query\"],"
                                        + "\"type\":\"web\",\"dataState\":\"final\","
                                        + "\"rowLimit\":2,\"startRow\":"
                                        + startRow
                                        + "}"));
    }

    /** One report page; each query adds one row with the fixture metrics. */
    private String page(String date, String... queries) {
        StringBuilder rows =
                new StringBuilder("{\"responseAggregationType\":\"byProperty\",\"rows\":[");
        for (int i = 0; i < queries.length; i++) {
            if (i > 0) {
                rows.append(',');
            }
            rows.append("{\"keys\":[\"")
                    .append(date)
                    .append("\",\"")
                    .append(queries[i])
                    .append(
                            "\"],\"clicks\":10.0,\"impressions\":100.0,\"ctr\":0.1,\"position\":1.5}");
        }
        return rows.append("]}").toString();
    }
}
