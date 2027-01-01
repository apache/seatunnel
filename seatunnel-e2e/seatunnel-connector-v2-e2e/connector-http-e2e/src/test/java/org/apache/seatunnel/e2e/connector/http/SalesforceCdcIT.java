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

package org.apache.seatunnel.e2e.connector.http;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.mockserver.client.MockServerClient;
import org.mockserver.matchers.MatchType;
import org.mockserver.matchers.Times;
import org.mockserver.model.HttpRequest;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.awaitility.Awaitility.await;
import static org.mockserver.model.HttpRequest.request;
import static org.mockserver.model.HttpResponse.response;
import static org.mockserver.model.JsonBody.json;

/**
 * Runs the Salesforce CDC factory, reader, checkpoint and Console sink through real Zeta jobs. The
 * protocol server is scripted; this does not replace a Salesforce tenant acceptance test.
 */
class SalesforceCdcIT extends TestSuiteBase implements TestResource {
    private static final String CONFIG = "/salesforce_cdc_to_console.conf";
    private static final String CHANNEL = "/data/AccountChangeEvent";
    private final ObjectMapper mapper = new ObjectMapper();
    private GenericContainer<?> server;
    private MockServerClient mock;

    @BeforeAll
    @Override
    public void startUp() {
        server =
                new GenericContainer<>(DockerImageName.parse("mockserver/mockserver:5.14.0"))
                        .withNetwork(NETWORK)
                        .withNetworkAliases("salesforce-cdc-mock")
                        .withExposedPorts(1080)
                        .waitingFor(Wait.forHttp("/").forStatusCode(404));
        server.start();
        mock = new MockServerClient(server.getHost(), server.getMappedPort(1080));
    }

    @AfterAll
    @Override
    public void tearDown() {
        if (mock != null) {
            mock.close();
        }
        if (server != null) {
            server.close();
        }
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason = "Uses Zeta checkpoint restoration and job status APIs")
    void emitsOrderedEnvelopesAndRestoresTheSavedReplayId(TestContainer container)
            throws Exception {
        List<String> firstEvents =
                Arrays.asList(
                        event(101, "CREATE"),
                        event(102, "UPDATE"),
                        event(103, "DELETE"),
                        event(104, "UNDELETE"));
        script(false, firstEvents);
        int baselineRows = rows(container).size();
        String firstJob = String.valueOf(JobIdGenerator.newJobId());
        String restoredJob = String.valueOf(JobIdGenerator.newJobId());
        ExecutorService submissions = Executors.newSingleThreadExecutor();
        Future<Container.ExecResult> running = null;
        Future<Container.ExecResult> restored = null;
        try {
            running = submissions.submit(() -> container.executeJob(CONFIG, firstJob));
            List<String> expected = new ArrayList<>();
            for (String event : firstEvents) {
                expected.add(row(event));
            }
            await().atMost(90, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        "RUNNING", container.getJobStatus(firstJob));
                                List<String> actual = rows(container);
                                Assertions.assertEquals(
                                        expected, actual.subList(baselineRows, actual.size()));
                            });
            long before = container.getCompletedCheckpointCount(firstJob);
            await().atMost(60, TimeUnit.SECONDS)
                    .until(() -> container.getCompletedCheckpointCount(firstJob) > before + 1);
            success(container.savepointJob(firstJob));
            success(running.get(60, TimeUnit.SECONDS));
            assertReplay(-2L);

            String nextEvent = event(105, "UPDATE");
            script(false, Arrays.asList(nextEvent));
            restored =
                    submissions.submit(
                            () ->
                                    container.restoreJobWithCheckpoint(
                                            CONFIG, firstJob, restoredJob));
            List<String> recovered = new ArrayList<>(expected);
            recovered.add(row(nextEvent));
            await().atMost(90, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        "RUNNING", container.getJobStatus(restoredJob));
                                List<String> actual = rows(container);
                                Assertions.assertEquals(
                                        recovered, actual.subList(baselineRows, actual.size()));
                                assertReplay(104L);
                            });
            long restoredBefore = container.getCompletedCheckpointCount(restoredJob);
            await().atMost(60, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    container.getCompletedCheckpointCount(restoredJob)
                                            > restoredBefore + 1);
            success(container.savepointJob(restoredJob));
            success(restored.get(60, TimeUnit.SECONDS));
        } finally {
            try {
                if (restored != null && !restored.isDone()) {
                    container.cancelJob(restoredJob);
                    restored.get(60, TimeUnit.SECONDS);
                }
                if (running != null && !running.isDone()) {
                    container.cancelJob(firstJob);
                    running.get(60, TimeUnit.SECONDS);
                }
            } finally {
                submissions.shutdownNow();
                Assertions.assertTrue(submissions.awaitTermination(30, TimeUnit.SECONDS));
            }
        }
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason =
                    "Asserts the Zeta job fails rather than silently skipping a replay gap")
    void invalidReplayFailsTheJobWithoutResubscribingAtLatest(TestContainer container)
            throws Exception {
        script(true, new ArrayList<>());
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        Container.ExecResult result = container.executeJob(CONFIG, jobId);
        Assertions.assertNotEquals(0, result.getExitCode());
        Assertions.assertEquals("FAILED", container.getJobStatus(jobId));
        Assertions.assertTrue(
                (result.getStdout() + result.getStderr() + container.getServerLogs())
                        .contains("replay position is invalid or expired"));
        assertReplay(-2L);
    }

    private void script(boolean expired, List<String> events) {
        mock.reset();
        mock.when(request().withMethod("POST").withPath("/services/oauth2/token"))
                .respond(
                        response()
                                .withStatusCode(200)
                                .withHeader("Content-Type", "application/json")
                                .withBody(
                                        "{\"access_token\":\"test-token\",\"instance_url\":\"http://salesforce-cdc-mock:1080\"}"));
        mock.when(meta("/meta/handshake"))
                .respond(
                        response()
                                .withStatusCode(200)
                                .withBody(
                                        "[{\"channel\":\"/meta/handshake\",\"successful\":true,\"clientId\":\"it-client\",\"ext\":{\"replay\":true}}]"));
        // A new session first connects with timeout zero. Deliver events only on the next
        // long poll so a source that subscribes but never polls cannot pass this test.
        String connected = "{\"channel\":\"/meta/connect\",\"successful\":true}";
        mock.when(meta("/meta/connect"), Times.once())
                .respond(response().withStatusCode(200).withBody("[" + connected + "]"));
        if (!events.isEmpty()) {
            mock.when(meta("/meta/connect"), Times.once())
                    .respond(
                            response()
                                    .withStatusCode(200)
                                    .withBody(
                                            "["
                                                    + connected
                                                    + ","
                                                    + String.join(",", events)
                                                    + "]"));
        }
        mock.when(meta("/meta/connect"))
                .respond(
                        response()
                                .withStatusCode(200)
                                .withBody("[{\"channel\":\"/meta/connect\",\"successful\":true}]"));
        mock.when(meta("/meta/disconnect"))
                .respond(
                        response()
                                .withStatusCode(200)
                                .withBody(
                                        "[{\"channel\":\"/meta/disconnect\",\"successful\":true}]"));
        String subscribe =
                "{\"channel\":\"/meta/subscribe\",\"subscription\":\""
                        + CHANNEL
                        + "\",\"successful\":"
                        + !expired
                        + (expired
                                ? ",\"error\":\"400::ReplayId invalid or outside retention\""
                                : "")
                        + "}";
        mock.when(meta("/meta/subscribe"), Times.once())
                .respond(response().withStatusCode(200).withBody("[" + subscribe + "]"));
    }

    private HttpRequest meta(String channel) {
        return request()
                .withMethod("POST")
                .withPath("/cometd/59.0")
                .withHeader("Authorization", "Bearer test-token")
                .withBody(
                        json(
                                "[{\"channel\":\"" + channel + "\"}]",
                                MatchType.ONLY_MATCHING_FIELDS));
    }

    private void assertReplay(long expected) throws Exception {
        HttpRequest[] requests = mock.retrieveRecordedRequests(meta("/meta/subscribe"));
        Assertions.assertEquals(
                1, requests.length, "One subscription per session, with no fallback");
        JsonNode subscribe = mapper.readTree(requests[0].getBodyAsString()).get(0);
        Assertions.assertEquals(
                expected, subscribe.path("ext").path("replay").path(CHANNEL).longValue());
    }

    private List<String> rows(TestContainer container) {
        return Arrays.stream(container.getServerLogs().split("\\R"))
                .filter(line -> line.contains("SeaTunnelRow#kind=INSERT : " + CHANNEL + ", "))
                .map(
                        line ->
                                line.substring(
                                        line.indexOf("SeaTunnelRow#kind=INSERT : ")
                                                + "SeaTunnelRow#kind=INSERT : ".length()))
                .collect(Collectors.toList());
    }

    private String row(String event) throws Exception {
        JsonNode data = mapper.readTree(event).path("data");
        JsonNode payload = data.path("payload");
        JsonNode header = payload.path("ChangeEventHeader");
        return CHANNEL
                + ", "
                + data.path("event").path("replayId").longValue()
                + ", "
                + header.path("changeType").asText()
                + ", Account, "
                + header.path("recordIds")
                + ", "
                + header
                + ", "
                + payload;
    }

    private String event(long replay, String type) {
        return "{\"channel\":\""
                + CHANNEL
                + "\",\"data\":{\"event\":{\"replayId\":"
                + replay
                + "},\"payload\":{\"ChangeEventHeader\":{\"entityName\":\"Account\",\"changeType\":\""
                + type
                + "\",\"recordIds\":[\"001CDC_IT\"],\"commitTimestamp\":1735689600000,"
                + "\"transactionKey\":\"cdc-it-"
                + replay
                + "\",\"changedFields\":[\"Phone\"]},"
                + "\"Phone\":null,\"Name\":\"cdc-it-"
                + replay
                + "\"}}}";
    }

    private void success(Container.ExecResult result) {
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
    }
}
