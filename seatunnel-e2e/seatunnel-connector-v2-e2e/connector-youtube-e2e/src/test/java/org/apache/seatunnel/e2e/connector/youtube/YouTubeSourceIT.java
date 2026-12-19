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

package org.apache.seatunnel.e2e.connector.youtube;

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
 * E2E fixtures against a mock YouTube Data API origin: no live credentials. The job's base_url
 * points at the mock server container, so the connector behaves exactly as against
 * youtube.googleapis.com.
 */
public class YouTubeSourceIT extends TestSuiteBase implements TestResource {
    private static final String API_KEY = "AIzaSy0000000000000000000000000000000000000";
    private static final String CHANNEL_ID = "UC0000000000000000000000";
    private static final String PLAYLIST_ID = "PL00000000000000000000000000000000";

    private GenericContainer<?> fixture;
    private MockServerClient client;

    @BeforeAll
    @Override
    public void startUp() {
        fixture =
                new GenericContainer<>(DockerImageName.parse("mockserver/mockserver:5.14.0"))
                        .withNetwork(NETWORK)
                        .withNetworkAliases("youtube-fixture")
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

    private static String uploadActivity(String id, String videoId) {
        return "{\"id\":\""
                + id
                + "\",\"snippet\":{\"publishedAt\":\"2024-01-01T00:00:00Z\",\"channelId\":\""
                + CHANNEL_ID
                + "\",\"channelTitle\":\"fixture-channel\",\"type\":\"upload\","
                + "\"title\":\"upload-title\",\"description\":\"upload-desc\"},"
                + "\"contentDetails\":{\"upload\":{\"videoId\":\""
                + videoId
                + "\"}}}";
    }

    private static String playlistItem(String id, int position) {
        return "{\"id\":\""
                + id
                + "\",\"snippet\":{\"publishedAt\":\"2024-01-02T03:04:05Z\",\"channelId\":\""
                + CHANNEL_ID
                + "\",\"channelTitle\":\"fixture-channel\",\"title\":\"item-"
                + id
                + "\","
                + "\"description\":\"item-desc\",\"playlistId\":\""
                + PLAYLIST_ID
                + "\",\"position\":"
                + position
                + ",\"resourceId\":{\"kind\":\"youtube#video\",\"videoId\":\"vid-"
                + id
                + "\"}},"
                + "\"contentDetails\":{\"videoId\":\"vid-"
                + id
                + "\",\"videoPublishedAt\":\"2024-01-01T00:00:10Z\"},"
                + "\"status\":{\"privacyStatus\":\"public\"}}";
    }

    /** Ordinary paginated activities read: one page token, then the last page. */
    @TestTemplate
    void readsPaginatedActivitiesWindow(TestContainer container) throws Exception {
        client.reset();
        // Registered later-first: mockserver prefers the newest matching expectation, so the
        // pageToken request resolves to the page-two body and the plain request to page one.
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath("/youtube/v3/activities")
                                .withQueryStringParameter("pageToken", "E2"),
                        Times.once())
                .respond(
                        jsonPage(
                                "{\"kind\":\"youtube#activityListResponse\",\"items\":["
                                        + uploadActivity("act-3", "v3")
                                        + "],\"pageInfo\":{\"totalResults\":3,"
                                        + "\"resultsPerPage\":2}}"));
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath("/youtube/v3/activities")
                                .withQueryStringParameter("channelId", CHANNEL_ID),
                        Times.once())
                .respond(
                        jsonPage(
                                "{\"kind\":\"youtube#activityListResponse\",\"items\":["
                                        + uploadActivity("act-1", "v1")
                                        + ","
                                        + uploadActivity("act-2", "v2")
                                        + "],\"nextPageToken\":\"E2\","
                                        + "\"pageInfo\":{\"totalResults\":3,\"resultsPerPage\":2}}"));

        Container.ExecResult execResult =
                container.executeJob("/youtube/youtube_activities_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    /** A playlist_items read over the mock origin: three items, the key query param proven. */
    @TestTemplate
    void readsPlaylistItemsWindow(TestContainer container) throws Exception {
        client.reset();
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath("/youtube/v3/playlistItems")
                                .withQueryStringParameter("playlistId", PLAYLIST_ID)
                                .withHeader("X-Goog-Api-Key", API_KEY),
                        Times.once())
                .respond(
                        jsonPage(
                                "{\"kind\":\"youtube#playlistItemListResponse\",\"items\":["
                                        + playlistItem("pli-1", 0)
                                        + ","
                                        + playlistItem("pli-2", 1)
                                        + ","
                                        + playlistItem("pli-3", 2)
                                        + "],\"pageInfo\":{\"totalResults\":3,"
                                        + "\"resultsPerPage\":3}}"));

        Container.ExecResult execResult =
                container.executeJob("/youtube/youtube_playlist_items_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    /** One injected 429 with Retry-After, then the page succeeds: the window is never skipped. */
    @TestTemplate
    void retries429AndFinishesTheWindow(TestContainer container) throws Exception {
        client.reset();
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath("/youtube/v3/activities")
                                .withQueryStringParameter("channelId", CHANNEL_ID),
                        Times.once())
                .respond(
                        HttpResponse.response()
                                .withStatusCode(429)
                                .withHeader("Retry-After", "1")
                                .withBody(
                                        "{\"error\":{\"code\":429,\"message\":"
                                                + "\"rate limit exceeded\"}}"));
        client.when(
                        HttpRequest.request()
                                .withMethod("GET")
                                .withPath("/youtube/v3/activities")
                                .withQueryStringParameter("channelId", CHANNEL_ID),
                        Times.once())
                .respond(
                        jsonPage(
                                "{\"kind\":\"youtube#activityListResponse\",\"items\":["
                                        + uploadActivity("act-4", "v4")
                                        + "],\"pageInfo\":{\"totalResults\":1,"
                                        + "\"resultsPerPage\":2}}"));

        Container.ExecResult execResult =
                container.executeJob("/youtube/youtube_activities_retry_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }
}
