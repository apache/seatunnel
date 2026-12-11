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

package org.apache.seatunnel.connectors.seatunnel.youtube;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;

import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Reader-level tests against a MockWebServer, covering the design-note contract matrix. */
class YouTubeSourceReaderTest {
    /** Low-entropy fixtures: real shapes, safe for public repositories. */
    private static final String API_KEY = "AIzaSy0000000000000000000000000000000000000";

    private static final String CHANNEL_ID = "UC0000000000000000000000";
    private static final String PLAYLIST_ID = "PL00000000000000000000000000000000";

    private MockWebServer server;

    @BeforeEach
    void startServer() throws IOException {
        server = new MockWebServer();
        server.start();
    }

    @AfterEach
    void stopServer() throws IOException {
        server.shutdown();
    }

    static Map<String, Object> activitiesOptions(String end) {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("api_key", API_KEY);
        options.put("resource", "activities");
        options.put("channel_id", CHANNEL_ID);
        options.put("start_date", "2024-01-01T00:00:00Z");
        if (end != null) {
            options.put("end_date", end);
        }
        options.put("page_size", 2);
        options.put("retry_attempts", 0);
        return options;
    }

    static Map<String, Object> playlistItemsOptions() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("api_key", API_KEY);
        options.put("resource", "playlist_items");
        options.put("playlist_id", PLAYLIST_ID);
        options.put("page_size", 2);
        options.put("retry_attempts", 0);
        return options;
    }

    private Map<String, Object> mockOptions(Map<String, Object> options) {
        // MockWebServer serves plain http: the test-only insecure switch covers it, mirroring
        // how the e2e fixture points the connector at the mock container.
        options.put("base_url", server.url("/").toString());
        options.put("allow_insecure_url", true);
        return options;
    }

    private static MockResponse jsonResponse(String body) {
        return new MockResponse().setHeader("Content-Type", "application/json").setBody(body);
    }

    static String uploadActivity(String id, String videoId) {
        return "{\"id\":\""
                + id
                + "\",\"snippet\":{\"publishedAt\":\"2024-01-01T00:00:00Z\",\"channelId\":\""
                + CHANNEL_ID
                + "\",\"channelTitle\":\"fixture-channel\",\"type\":\"upload\","
                + "\"title\":\"upload-title\",\"description\":\"upload-desc\"},"
                + "\"contentDetails\":{\"upload\":{\"videoId\":\""
                + videoId
                + "\"}},\"unknown_extra\":\"ignored\"}";
    }

    static String playlistItemActivity(String id, String playlistItemId) {
        return "{\"id\":\""
                + id
                + "\",\"snippet\":{\"publishedAt\":\"2024-01-01T00:00:00Z\",\"channelId\":\""
                + CHANNEL_ID
                + "\",\"channelTitle\":\"fixture-channel\",\"type\":\"playlistItem\","
                + "\"title\":\"add-title\",\"description\":\"add-desc\"},"
                + "\"contentDetails\":{\"playlistItem\":{\"playlistId\":\""
                + PLAYLIST_ID
                + "\",\"playlistItemId\":\""
                + playlistItemId
                + "\",\"resourceId\":{\"kind\":\"youtube#video\",\"videoId\":\"vid-pl\"}}}}";
    }

    static String subscriptionActivity(String id, String subscribedChannelId) {
        return "{\"id\":\""
                + id
                + "\",\"snippet\":{\"publishedAt\":\"2024-01-01T00:00:00Z\",\"channelId\":\""
                + CHANNEL_ID
                + "\",\"channelTitle\":\"fixture-channel\",\"type\":\"subscription\","
                + "\"title\":\"sub-title\",\"description\":\"sub-desc\"},"
                + "\"contentDetails\":{\"subscription\":{\"resourceId\":"
                + "{\"kind\":\"youtube#channel\",\"channelId\":\""
                + subscribedChannelId
                + "\"}}}}";
    }

    static String playlistItem(String id, int position, String title, boolean includeVideoOwner) {
        String owner =
                includeVideoOwner
                        ? ",\"videoOwnerChannelTitle\":\"owner-title\","
                                + "\"videoOwnerChannelId\":\"UC0000000000000000000099\""
                        : "";
        // For inaccessible (private/deleted) videos the API omits the owner and publish fields;
        // contentDetails.videoId stays because the item still references the video.
        String publishedAt =
                includeVideoOwner ? ",\"videoPublishedAt\":\"2024-01-01T00:00:10Z\"" : "";
        return "{\"id\":\""
                + id
                + "\",\"snippet\":{\"publishedAt\":\"2024-01-02T03:04:05Z\",\"channelId\":\""
                + CHANNEL_ID
                + "\",\"channelTitle\":\"fixture-channel\",\"title\":\""
                + title
                + "\",\"description\":\"item-desc\","
                + "\"playlistId\":\""
                + PLAYLIST_ID
                + "\",\"position\":"
                + position
                + ",\"resourceId\":{\"kind\":\"youtube#video\",\"videoId\":\"vid-"
                + id
                + "\"}"
                + owner
                + "},"
                + "\"contentDetails\":{\"videoId\":\"vid-"
                + id
                + "\""
                + publishedAt
                + "},"
                + "\"status\":{\"privacyStatus\":\"public\"}}";
    }

    static String activitiesPage(String nextPageToken, String... activities) {
        StringBuilder rows = new StringBuilder();
        for (String activity : activities) {
            rows.append(activity).append(",");
        }
        return ("{\"kind\":\"youtube#activityListResponse\",\"etag\":\"e\","
                + "\"items\":["
                + rows.substring(0, Math.max(0, rows.length() - 1))
                + "]"
                + (nextPageToken == null ? "" : ",\"nextPageToken\":\"" + nextPageToken + "\"")
                + ",\"pageInfo\":{\"totalResults\":"
                + activities.length
                + ",\"resultsPerPage\":2}}");
    }

    static String playlistItemsPage(String nextPageToken, String... items) {
        StringBuilder rows = new StringBuilder();
        for (String item : items) {
            rows.append(item).append(",");
        }
        return ("{\"kind\":\"youtube#playlistItemListResponse\",\"etag\":\"e\","
                + "\"items\":["
                + rows.substring(0, Math.max(0, rows.length() - 1))
                + "]"
                + (nextPageToken == null ? "" : ",\"nextPageToken\":\"" + nextPageToken + "\"")
                + ",\"pageInfo\":{\"totalResults\":"
                + items.length
                + ",\"resultsPerPage\":2}}");
    }

    static RecordingContext context() {
        return new RecordingContext();
    }

    static Collector<SeaTunnelRow> collector(List<SeaTunnelRow> collected) {
        return new Collector<SeaTunnelRow>() {
            @Override
            public void collect(SeaTunnelRow record) {
                collected.add(record);
            }

            @Override
            public Object getCheckpointLock() {
                return collected;
            }
        };
    }

    private List<SeaTunnelRow> readAll(YouTubeSourceReader reader) throws Exception {
        List<SeaTunnelRow> collected = new ArrayList<>();
        reader.open();
        reader.internalPollNext(collector(collected));
        return collected;
    }

    // 1. activities request construction: key parameter, part, channelId and the window mapping.
    @Test
    void activitiesRequestCarriesKeyChannelAndWindow() throws Exception {
        server.enqueue(jsonResponse(activitiesPage(null, uploadActivity("act-1", "vid1"))));
        YouTubeSourceReader reader =
                new YouTubeSourceReader(
                        new YouTubeConfig(
                                ReadonlyConfig.fromMap(
                                        mockOptions(activitiesOptions("2024-02-01T03:04:05Z")))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);

        RecordedRequest request = server.takeRequest();
        Assertions.assertNull(request.getHeader("Authorization"), "no OAuth header: public read");
        Assertions.assertEquals(
                API_KEY, request.getHeader("X-Goog-Api-Key"), "the API key travels in the header");
        Assertions.assertFalse(request.getPath().contains("key="), "the key never joins the query");
        Assertions.assertEquals(
                "/youtube/v3/activities?part=id,snippet,contentDetails&channelId="
                        + CHANNEL_ID
                        + "&publishedAfter=2024-01-01T00%3A00%3A00Z"
                        + "&publishedBefore=2024-02-01T03%3A04%3A05Z"
                        + "&maxResults=2",
                request.getPath());
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals(12, rows.get(0).getArity(), "activities layout is 12 columns");
        Assertions.assertEquals("act-1", rows.get(0).getField(0));
        Assertions.assertEquals("upload", rows.get(0).getField(4));
        Assertions.assertEquals("vid1", rows.get(0).getField(7), "upload videoId extracted");
    }

    // 2. the contentDetails polymorphism: only the branch matching snippet.type is filled.
    @Test
    void contentDetailsBranchFollowsSnippetType() throws Exception {
        server.enqueue(
                jsonResponse(
                        activitiesPage(
                                null,
                                uploadActivity("act-u", "vu"),
                                playlistItemActivity("act-p", "PLI1"),
                                subscriptionActivity("act-s", "UC0000000000000000000099"))));
        YouTubeSourceReader reader =
                new YouTubeSourceReader(
                        new YouTubeConfig(
                                ReadonlyConfig.fromMap(
                                        mockOptions(activitiesOptions("2024-01-02")))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);

        Assertions.assertEquals(3, rows.size());
        SeaTunnelRow upload = rows.get(0);
        Assertions.assertEquals("vu", upload.getField(7));
        Assertions.assertNull(upload.getField(8), "an upload has no playlistItem branch");
        Assertions.assertNull(upload.getField(11), "an upload has no subscription branch");
        SeaTunnelRow playlistItem = rows.get(1);
        Assertions.assertEquals(PLAYLIST_ID, playlistItem.getField(8));
        Assertions.assertEquals("PLI1", playlistItem.getField(9));
        Assertions.assertEquals("vid-pl", playlistItem.getField(10));
        Assertions.assertNull(playlistItem.getField(7), "a playlistItem has no upload branch");
        SeaTunnelRow subscription = rows.get(2);
        Assertions.assertEquals("UC0000000000000000000099", subscription.getField(11));
        Assertions.assertNull(subscription.getField(7));
    }

    // 3. playlist_items request construction: playlistId, the status-bearing part, no window.
    @Test
    void playlistItemsRequestHasNoWindowAndStatusPart() throws Exception {
        server.enqueue(
                jsonResponse(playlistItemsPage(null, playlistItem("pli-1", 0, "first", true))));
        YouTubeSourceReader reader =
                new YouTubeSourceReader(
                        new YouTubeConfig(
                                ReadonlyConfig.fromMap(mockOptions(playlistItemsOptions()))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);

        RecordedRequest request = server.takeRequest();
        Assertions.assertEquals(
                API_KEY,
                request.getHeader("X-Goog-Api-Key"),
                "the playlist read authenticates with the same header");
        Assertions.assertEquals(
                "/youtube/v3/playlistItems?part=id,snippet,contentDetails,status&playlistId="
                        + PLAYLIST_ID
                        + "&maxResults=2",
                request.getPath());
        Assertions.assertEquals(13, rows.get(0).getArity(), "playlist_items layout is 13 columns");
    }

    // 4. playlist_items schema: position is INT, timestamps are verbatim text, owner nulls on
    // private/deleted placeholders.
    @Test
    void playlistItemsSchemaExtraction() throws Exception {
        server.enqueue(
                jsonResponse(
                        playlistItemsPage(
                                null,
                                playlistItem("pli-1", 0, "first", true),
                                playlistItem("pli-2", 1, "Private video", false))));
        YouTubeSourceReader reader =
                new YouTubeSourceReader(
                        new YouTubeConfig(
                                ReadonlyConfig.fromMap(mockOptions(playlistItemsOptions()))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);

        SeaTunnelRow first = rows.get(0);
        Assertions.assertEquals(0, first.getField(2), "position parses to INT");
        Assertions.assertEquals(
                "2024-01-02T03:04:05Z", first.getField(3), "publishedAt kept as text");
        Assertions.assertEquals("vid-pli-1", first.getField(4));
        Assertions.assertEquals("UC0000000000000000000099", first.getField(9));
        Assertions.assertEquals("2024-01-01T00:00:10Z", first.getField(11));
        Assertions.assertEquals("public", first.getField(12));
        SeaTunnelRow placeholder = rows.get(1);
        Assertions.assertEquals("Private video", placeholder.getField(5));
        Assertions.assertNull(
                placeholder.getField(9), "videoOwnerChannelId is omitted for inaccessible videos");
        Assertions.assertNull(placeholder.getField(10));
        Assertions.assertNull(placeholder.getField(11), "videoPublishedAt omitted likewise");
    }

    // 5. the listing follows nextPageToken, encodes an opaque token on the round trip, and
    // terminates when the token is absent.
    @Test
    void followsNextPageTokenEncodesItAndStopsWhenAbsent() throws Exception {
        // The token carries delimiters that would otherwise corrupt the query string.
        server.enqueue(jsonResponse(activitiesPage("TOK&EN=2/3", uploadActivity("act-1", "v1"))));
        server.enqueue(
                jsonResponse(
                        activitiesPage(
                                null,
                                uploadActivity("act-2", "v2"),
                                uploadActivity("act-3", "v3"))));
        YouTubeSourceReader reader =
                new YouTubeSourceReader(
                        new YouTubeConfig(
                                ReadonlyConfig.fromMap(
                                        mockOptions(activitiesOptions("2024-01-02")))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);

        Assertions.assertEquals(3, rows.size());
        server.takeRequest();
        RecordedRequest second = server.takeRequest();
        Assertions.assertEquals(
                "/youtube/v3/activities?part=id,snippet,contentDetails&channelId="
                        + CHANNEL_ID
                        + "&publishedAfter=2024-01-01T00%3A00%3A00Z"
                        + "&publishedBefore=2024-01-02T00%3A00%3A00Z"
                        + "&maxResults=2&pageToken=TOK%26EN%3D2%2F3",
                second.getPath(),
                "the follow-up page keeps the filters and encodes the server token");
        Assertions.assertEquals(2, server.getRequestCount());
    }

    // 6. an empty first page signals no more element without extra requests.
    @Test
    void emptyFirstPageEndsTheRead() throws Exception {
        server.enqueue(jsonResponse(activitiesPage(null)));
        RecordingContext context = context();
        YouTubeSourceReader reader =
                new YouTubeSourceReader(
                        new YouTubeConfig(
                                ReadonlyConfig.fromMap(
                                        mockOptions(activitiesOptions("2024-01-02")))),
                        context);
        Assertions.assertTrue(readAll(reader).isEmpty());
        Assertions.assertTrue(context.noMoreElement);
        Assertions.assertEquals(1, server.getRequestCount());
    }

    // 7. a repeated nextPageToken fails the read instead of looping.
    @Test
    void repeatedNextPageTokenFailsTheRead() throws Exception {
        server.enqueue(jsonResponse(activitiesPage("TOKEN-REPEAT", uploadActivity("act-1", "v1"))));
        server.enqueue(jsonResponse(activitiesPage("TOKEN-REPEAT", uploadActivity("act-2", "v2"))));
        YouTubeSourceReader reader =
                new YouTubeSourceReader(
                        new YouTubeConfig(
                                ReadonlyConfig.fromMap(
                                        mockOptions(activitiesOptions("2024-01-02")))),
                        context());
        List<SeaTunnelRow> collected = new ArrayList<>();
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class, () -> reader.internalPollNext(collector(collected)));
        Assertions.assertTrue(error.getMessage().contains("repeated nextPageToken"));
        Assertions.assertEquals(2, collected.size());
        Assertions.assertEquals(2, server.getRequestCount());
    }

    // 8. a non-string or empty token is rejected during parsing, before any request uses it.
    @Test
    void malformedTokensAreRejectedBeforeAnyRequest() throws Exception {
        String tokenPage =
                "{\"kind\":\"youtube#activityListResponse\",\"items\":[],"
                        + "\"nextPageToken\":\"\"}";
        server.enqueue(jsonResponse(tokenPage));
        YouTubeSourceReader reader =
                new YouTubeSourceReader(
                        new YouTubeConfig(
                                ReadonlyConfig.fromMap(
                                        mockOptions(activitiesOptions("2024-01-02")))),
                        context());
        List<SeaTunnelRow> collected = new ArrayList<>();
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class, () -> reader.internalPollNext(collector(collected)));
        Assertions.assertTrue(error.getMessage().contains("nextPageToken"), error.getMessage());
        Assertions.assertEquals(1, server.getRequestCount(), "no follow-up request is sent");
    }

    // 9. a reader re-created mid-pagination re-reads the whole window from the first page.
    @Test
    void restartRereadsTheWholeWindowFromTheFirstPage() throws Exception {
        YouTubeConfig config =
                new YouTubeConfig(
                        ReadonlyConfig.fromMap(mockOptions(activitiesOptions("2024-01-02"))));

        server.enqueue(jsonResponse(activitiesPage(null, uploadActivity("act-1", "v1"))));
        YouTubeSourceReader first = new YouTubeSourceReader(config, context());
        List<SeaTunnelRow> firstAttempt = new ArrayList<>(readAll(first));

        server.enqueue(jsonResponse(activitiesPage("TOKEN-2", uploadActivity("act-1", "v1"))));
        server.enqueue(jsonResponse(activitiesPage(null, uploadActivity("act-2", "v2"))));
        YouTubeSourceReader restarted = new YouTubeSourceReader(config, context());
        List<SeaTunnelRow> secondAttempt = readAll(restarted);

        Assertions.assertEquals(1, firstAttempt.size());
        Assertions.assertEquals(
                2, secondAttempt.size(), "the restart re-reads from page 0, never at the cursor");
        server.takeRequest();
        RecordedRequest restartFirst = server.takeRequest();
        Assertions.assertFalse(
                restartFirst.getPath().contains("pageToken"),
                "the restart's first request carries no token");
    }

    // 10. max_records fails the whole page before any row is emitted, never truncates.
    @Test
    void maxRecordsFailsInsteadOfTruncating() throws Exception {
        Map<String, Object> map = mockOptions(activitiesOptions("2024-01-02"));
        map.put("max_records", 1);
        server.enqueue(
                jsonResponse(
                        activitiesPage(
                                null,
                                uploadActivity("act-1", "v1"),
                                uploadActivity("act-2", "v2"))));
        YouTubeSourceReader reader =
                new YouTubeSourceReader(new YouTubeConfig(ReadonlyConfig.fromMap(map)), context());
        List<SeaTunnelRow> collected = new ArrayList<>();
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class, () -> reader.internalPollNext(collector(collected)));
        Assertions.assertTrue(error.getMessage().contains("max_records"), error.getMessage());
        Assertions.assertTrue(
                collected.isEmpty(), "an over-limit page never reaches the collector partially");
    }

    // 11. a 429 with Retry-After is retried and then succeeds.
    @Test
    void retryAfter429ThenSuccess() throws Exception {
        Map<String, Object> map = mockOptions(activitiesOptions("2024-01-02"));
        map.put("retry_attempts", 2);
        server.enqueue(
                new MockResponse().setResponseCode(429).setHeader("Retry-After", "1").setBody(""));
        server.enqueue(jsonResponse(activitiesPage(null, uploadActivity("act-1", "v1"))));
        YouTubeSourceReader reader =
                new YouTubeSourceReader(new YouTubeConfig(ReadonlyConfig.fromMap(map)), context());
        Assertions.assertEquals(1, readAll(reader).size());
        Assertions.assertEquals(2, server.getRequestCount());
    }

    // 12. retry exhaustion fails with page, attempts, status and the provider's error code - and
    // without the provider's response text.
    @Test
    void retryExhaustionFailsWithAnActionableError() throws Exception {
        Map<String, Object> map = mockOptions(activitiesOptions("2024-01-02"));
        map.put("retry_attempts", 1);
        String throttled =
                "{\"error\":{\"code\":429,\"message\":\"rate limit exceeded\","
                        + "\"errors\":[],\"status\":\"RESOURCE_EXHAUSTED\"}}";
        server.enqueue(
                new MockResponse()
                        .setResponseCode(429)
                        .setHeader("Retry-After", "1")
                        .setBody(throttled));
        server.enqueue(
                new MockResponse()
                        .setResponseCode(429)
                        .setHeader("Retry-After", "1")
                        .setBody(throttled));
        YouTubeSourceReader reader =
                new YouTubeSourceReader(new YouTubeConfig(ReadonlyConfig.fromMap(map)), context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("page 0"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains("2 attempts"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains("HTTP 429"), error.getMessage());
        Assertions.assertTrue(
                error.getMessage().contains("RESOURCE_EXHAUSTED"), error.getMessage());
        Assertions.assertFalse(
                error.getMessage().contains("rate limit exceeded"),
                "provider body text never reaches job diagnostics");
        Assertions.assertTrue(
                error.getMessage().contains("restarts the whole listing"), error.getMessage());
    }

    // 13. a 403 (quota/permission) fails immediately with the provider's error code, no retry
    // consumed, and no provider response text in the exception.
    @Test
    void quota403FailsImmediatelyWithRedactedError() throws Exception {
        Map<String, Object> map = mockOptions(activitiesOptions("2024-01-02"));
        map.put("retry_attempts", 3);
        server.enqueue(
                new MockResponse()
                        .setResponseCode(403)
                        .setBody(
                                "{\"error\":{\"code\":403,\"message\":\"The request is not properly"
                                        + " authorized.\",\"errors\":[],\"status\":"
                                        + "\"PERMISSION_DENIED\"}}"));
        YouTubeSourceReader reader =
                new YouTubeSourceReader(new YouTubeConfig(ReadonlyConfig.fromMap(map)), context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("403"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains("PERMISSION_DENIED"), error.getMessage());
        Assertions.assertTrue(
                error.getMessage().contains("quota"), "the message names the likely cause");
        Assertions.assertFalse(
                error.getMessage().contains("The request is not properly authorized."),
                "provider body text never reaches job diagnostics");
        Assertions.assertEquals(1, server.getRequestCount(), "a 403 is never retried");
    }

    // 14. retry delays: Retry-After is honored, everything is capped, junk falls back, a huge
    // header cannot overflow the conversion; and the retry wait ends early once the reader is
    // closed.
    @Test
    void retryDelayHonorsHeaderAndCapsItAndCloseEndsTheWait() throws Exception {
        Assertions.assertEquals(1000, YouTubeSourceReader.retryDelayMs(0, null));
        Assertions.assertEquals(2000, YouTubeSourceReader.retryDelayMs(1, null));
        Assertions.assertEquals(30000, YouTubeSourceReader.retryDelayMs(0, "30"));
        Assertions.assertEquals(
                YouTubeSourceReader.MAX_RETRY_WAIT_MS,
                YouTubeSourceReader.retryDelayMs(0, "3600"),
                "an oversized Retry-After is capped");
        Assertions.assertEquals(
                YouTubeSourceReader.MAX_RETRY_WAIT_MS,
                YouTubeSourceReader.retryDelayMs(0, "9223372036854775807"),
                "a maximal Retry-Second value cannot overflow the millisecond conversion");
        Assertions.assertEquals(
                4000, YouTubeSourceReader.retryDelayMs(2, "not-a-number"), "junk falls back");

        Map<String, Object> map = mockOptions(activitiesOptions("2024-01-02"));
        map.put("retry_attempts", 2);
        map.put("request_timeout_ms", "500");
        server.enqueue(
                new MockResponse()
                        .setResponseCode(429)
                        .setHeader("Retry-After", "60")
                        .setBody("{}"));
        YouTubeSourceReader reader =
                new YouTubeSourceReader(new YouTubeConfig(ReadonlyConfig.fromMap(map)), context());
        List<SeaTunnelRow> collected = new ArrayList<>();
        reader.open();
        // The closer waits for the first request to be served, so the 429 is already being
        // handled by the reader before close races it: the fixed delay cannot close the reader
        // before the retry path is exercised.
        Thread closer =
                new Thread(
                        () -> {
                            try {
                                server.takeRequest();
                                Thread.sleep(100);
                                reader.close();
                            } catch (Exception ignored) {
                            }
                        },
                        "youtube-test-closer");
        closer.start();
        long began = System.nanoTime();
        IOException error =
                Assertions.assertThrows(
                        IOException.class, () -> reader.internalPollNext(collector(collected)));
        long waitedMs = (System.nanoTime() - began) / 1000000L;
        closer.join();
        Assertions.assertTrue(error.getMessage().contains("cancelled"), error.getMessage());
        Assertions.assertTrue(
                waitedMs < 5000, "the close must cut the 60s wait, waited " + waitedMs + " ms");
    }

    // 16. a success envelope without items is malformed, not an empty export; the API answers
    // empty listings with "items":[].
    @Test
    void successWithoutItemsFailsAsMalformed() throws Exception {
        String omitted = "{\"kind\":\"youtube#activityListResponse\",\"nextPageToken\":\"T3\"}";
        server.enqueue(jsonResponse(omitted));
        server.enqueue(jsonResponse("{\"kind\":\"youtube#activityListResponse\",\"items\":null}"));
        YouTubeSourceReader reader =
                new YouTubeSourceReader(
                        new YouTubeConfig(
                                ReadonlyConfig.fromMap(
                                        mockOptions(activitiesOptions("2024-01-02")))),
                        context());
        List<SeaTunnelRow> collected = new ArrayList<>();
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class, () -> reader.internalPollNext(collector(collected)));
        Assertions.assertTrue(error.getMessage().contains("omitted items"), error.getMessage());
        Assertions.assertEquals(1, server.getRequestCount(), "no follow-up request is sent");

        YouTubeSourceReader nullItemsReader =
                new YouTubeSourceReader(
                        new YouTubeConfig(
                                ReadonlyConfig.fromMap(
                                        mockOptions(activitiesOptions("2024-01-02")))),
                        context());
        nullItemsReader.open();
        IOException nullError =
                Assertions.assertThrows(
                        IOException.class,
                        () -> nullItemsReader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(
                nullError.getMessage().contains("omitted items"), nullError.getMessage());
    }

    // 17. empty pages that keep yielding fresh cursors are bounded: the read fails after the
    // documented boundary instead of following the server forever.
    @Test
    void consecutiveEmptyPagesWithFreshTokensStopAtTheBound() throws Exception {
        for (int i = 1; i <= YouTubeSourceReader.MAX_EMPTY_PAGES; i++) {
            server.enqueue(jsonResponse(activitiesPage("fresh-empty-" + i)));
        }
        YouTubeSourceReader reader =
                new YouTubeSourceReader(
                        new YouTubeConfig(
                                ReadonlyConfig.fromMap(
                                        mockOptions(activitiesOptions("2024-01-02")))),
                        context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("no progress"), error.getMessage());
        Assertions.assertTrue(
                error.getMessage().contains("16 consecutive empty pages"), error.getMessage());
        Assertions.assertEquals(
                YouTubeSourceReader.MAX_EMPTY_PAGES,
                server.getRequestCount(),
                "one request per bounded empty page, no extra call after the failure");
    }

    // 15. cross-resource validation: each resource takes exactly its own filter options.
    @Test
    void configValidationRejectsCrossResourceAndAmbiguousInput() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new YouTubeConfig(
                                ReadonlyConfig.fromMap(activitiesOptions("2024-01-02T00:00:00"))),
                "a time without an offset is ambiguous and rejected");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = activitiesOptions(null);
                    map.remove("channel_id");
                    new YouTubeConfig(ReadonlyConfig.fromMap(map));
                },
                "activities without channel_id is rejected");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = activitiesOptions(null);
                    map.put("playlist_id", PLAYLIST_ID);
                    new YouTubeConfig(ReadonlyConfig.fromMap(map));
                },
                "activities with playlist_id is rejected");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = playlistItemsOptions();
                    map.remove("playlist_id");
                    new YouTubeConfig(ReadonlyConfig.fromMap(map));
                },
                "playlist_items without playlist_id is rejected");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = playlistItemsOptions();
                    map.put("channel_id", CHANNEL_ID);
                    new YouTubeConfig(ReadonlyConfig.fromMap(map));
                },
                "playlist_items with channel_id is rejected");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = playlistItemsOptions();
                    map.put("start_date", "2024-01-01T00:00:00Z");
                    new YouTubeConfig(ReadonlyConfig.fromMap(map));
                },
                "no server-side window exists for playlist_items, so start_date is rejected");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = playlistItemsOptions();
                    map.put("end_date", "2024-01-02T00:00:00Z");
                    new YouTubeConfig(ReadonlyConfig.fromMap(map));
                },
                "end_date is rejected for playlist_items as well");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = activitiesOptions(null);
                    map.put("resource", "search");
                    new YouTubeConfig(ReadonlyConfig.fromMap(map));
                },
                "an unknown resource is rejected");
        Assertions.assertEquals(
                50,
                new YouTubeConfig(
                                ReadonlyConfig.fromMap(
                                        withPageSize(activitiesOptions("2024-01-02"), 9000)))
                        .getPageSize(),
                "page_size is clamped to the API maximum");
        Assertions.assertEquals(
                1,
                new YouTubeConfig(
                                ReadonlyConfig.fromMap(
                                        withPageSize(activitiesOptions("2024-01-02"), 0)))
                        .getPageSize(),
                "page_size is clamped up to 1");
    }

    // 18. a body that keeps making progress under the socket inactivity gap still fails at
    // the shared elapsed deadline; the failure names the deadline, not a provider body.
    @Test
    void slowBodyFailsAtTheElapsedDeadline() throws Exception {
        Map<String, Object> map = mockOptions(activitiesOptions("2024-01-02"));
        map.put("retry_attempts", 0);
        map.put("request_timeout_ms", 1000);
        server.enqueue(
                new MockResponse()
                        .setHeader("Content-Type", "application/json")
                        .setBody(new okio.Buffer().write(new byte[2048]))
                        .throttleBody(1, 100, TimeUnit.MILLISECONDS));
        YouTubeSourceReader reader =
                new YouTubeSourceReader(new YouTubeConfig(ReadonlyConfig.fromMap(map)), context());
        reader.open();
        long began = System.nanoTime();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        long tookMs = (System.nanoTime() - began) / 1000000L;
        Assertions.assertTrue(
                error.getMessage().contains("request_timeout_ms deadline"), error.getMessage());
        Assertions.assertTrue(tookMs < 4000, "budget 1000 ms, took " + tookMs + " ms");
    }

    // 19. a close from another thread cuts an in-flight body read and surfaces it as a
    // cancellation instead of waiting for the socket or the deadline.
    @Test
    void closeCutsAnInFlightBodyRead() throws Exception {
        Map<String, Object> map = mockOptions(activitiesOptions("2024-01-02"));
        map.put("retry_attempts", 0);
        map.put("request_timeout_ms", 1500);
        server.enqueue(
                new MockResponse()
                        .setHeader("Content-Type", "application/json")
                        .setBody(new okio.Buffer().write(new byte[2048]))
                        .setBodyDelay(2000, TimeUnit.MILLISECONDS));
        YouTubeSourceReader reader =
                new YouTubeSourceReader(new YouTubeConfig(ReadonlyConfig.fromMap(map)), context());
        List<SeaTunnelRow> collected = new ArrayList<>();
        reader.open();
        Thread closer =
                new Thread(
                        () -> {
                            try {
                                server.takeRequest();
                                Thread.sleep(300);
                                reader.close();
                            } catch (Exception ignored) {
                            }
                        },
                        "youtube-close-interrupt");
        closer.start();
        long began = System.nanoTime();
        IOException error =
                Assertions.assertThrows(
                        IOException.class, () -> reader.internalPollNext(collector(collected)));
        long waitedMs = (System.nanoTime() - began) / 1000000L;
        closer.join();
        Assertions.assertTrue(error.getMessage().contains("cancelled"), error.getMessage());
        Assertions.assertFalse(
                error.getMessage().contains("deadline"),
                "a closed reader cancels the read, it is not a deadline failure");
        Assertions.assertTrue(waitedMs < 6000, "close cuts the read, waited " + waitedMs + " ms");
    }

    // 20. unexpected provider status values fold into the fixed bounded marker instead of
    // reaching job diagnostics verbatim; a well-formed status still passes through.
    @Test
    void unexpectedStatusValuesFoldIntoTheBoundedMarker() throws Exception {
        Map<String, Object> map = mockOptions(activitiesOptions("2024-01-02"));
        map.put("retry_attempts", 0);

        String oversized =
                "PERMISSION_DENIED_with_a_status_string_longer_than_thirty_two_characters";
        server.enqueue(
                new MockResponse()
                        .setResponseCode(403)
                        .setBody(
                                "{\"error\":{\"code\":403,\"message\":\"m\",\"status\":\""
                                        + oversized
                                        + "\"}}"));
        YouTubeSourceReader reader =
                new YouTubeSourceReader(new YouTubeConfig(ReadonlyConfig.fromMap(map)), context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("unexpected-field"), error.getMessage());
        Assertions.assertFalse(
                error.getMessage().contains(oversized),
                "the raw oversized status value never reaches job diagnostics");

        server.enqueue(
                new MockResponse()
                        .setResponseCode(403)
                        .setBody(
                                "{\"error\":{\"code\":403,\"message\":\"m\",\"status\":\"PERMISSION DENIED\"}}"));
        YouTubeSourceReader spaced =
                new YouTubeSourceReader(new YouTubeConfig(ReadonlyConfig.fromMap(map)), context());
        spaced.open();
        error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> spaced.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("unexpected-field"), error.getMessage());

        server.enqueue(
                new MockResponse()
                        .setResponseCode(403)
                        .setBody(
                                "{\"error\":{\"code\":403,\"message\":\"m\",\"status\":\"PERMISSION_DENIED\"}}"));
        YouTubeSourceReader clean =
                new YouTubeSourceReader(new YouTubeConfig(ReadonlyConfig.fromMap(map)), context());
        clean.open();
        error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> clean.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("PERMISSION_DENIED"), error.getMessage());
        Assertions.assertFalse(error.getMessage().contains("unexpected"), error.getMessage());
    }

    private static Map<String, Object> withPageSize(Map<String, Object> map, int value) {
        map.put("page_size", value);
        return map;
    }

    // 21. transport header deadline: a server that keeps the header phase progressing - one
    // byte every 500 ms, each within the socket inactivity gap - must still fail at the
    // elapsed deadline instead of blocking until the last header byte.
    @Test
    void slowDrippingHeadersFailAtTheElapsedDeadline() throws Exception {
        try (DrippingHeaderServer dripping = new DrippingHeaderServer(500)) {
            Map<String, Object> map = activitiesOptions("2024-01-02");
            map.put("base_url", dripping.baseUrl());
            map.put("allow_insecure_url", true);
            map.put("retry_attempts", 0);
            map.put("request_timeout_ms", 1500);
            YouTubeSourceReader reader =
                    new YouTubeSourceReader(
                            new YouTubeConfig(ReadonlyConfig.fromMap(map)), context());
            reader.open();
            long began = System.nanoTime();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> reader.internalPollNext(collector(new ArrayList<>())));
            long tookMs = (System.nanoTime() - began) / 1000000L;
            Assertions.assertTrue(
                    error.getMessage().contains("request_timeout_ms deadline"), error.getMessage());
            Assertions.assertTrue(
                    tookMs < 4000,
                    "headers that keep progressing still fail at the deadline, took "
                            + tookMs
                            + " ms");
        }
    }

    // 22. reader close ends an in-flight header read: the same progressing header stream,
    // closed while the transport is registered and waiting for headers - synchronized by a
    // barrier on the accepted connection, not a sleep - surfaces as a cancellation instead of a
    // deadline failure, and the header worker thread completes as well.
    @Test
    void closeCutsAnInFlightHeaderRead() throws Exception {
        try (DrippingHeaderServer dripping = new DrippingHeaderServer(500)) {
            Map<String, Object> map = activitiesOptions("2024-01-02");
            map.put("base_url", dripping.baseUrl());
            map.put("allow_insecure_url", true);
            map.put("retry_attempts", 0);
            map.put("request_timeout_ms", 1500);
            YouTubeSourceReader reader =
                    new YouTubeSourceReader(
                            new YouTubeConfig(ReadonlyConfig.fromMap(map)), context());
            reader.open();
            Thread closer =
                    new Thread(
                            () -> {
                                try {
                                    // The barrier: the transport has admitted the request and
                                    // connected, so this close exercises the registration window
                                    // deterministically instead of racing a fixed sleep.
                                    dripping.awaitAccepted();
                                    reader.close();
                                } catch (Exception ignored) {
                                }
                            },
                            "youtube-header-close");
            closer.start();
            long began = System.nanoTime();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> reader.internalPollNext(collector(new ArrayList<>())));
            long waitedMs = (System.nanoTime() - began) / 1000000L;
            closer.join();
            Assertions.assertTrue(error.getMessage().contains("cancelled"), error.getMessage());
            Assertions.assertFalse(
                    error.getMessage().contains("deadline"),
                    "a closed reader cancels the header read, it is not a deadline failure");
            Assertions.assertTrue(
                    waitedMs < 4000, "close cuts the header wait, waited " + waitedMs + " ms");
            assertHeaderWorkersIdle();
        }
    }

    // 23. a plaintext or structured base_url is rejected at validation, before any request: the
    // api_key must never be sent to an unvalidated endpoint.
    @Test
    void insecureBaseUrlIsRejectedAtValidation() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = activitiesOptions("2024-01-02");
                    map.put("base_url", "http://youtube.googleapis.com");
                    new YouTubeConfig(ReadonlyConfig.fromMap(map));
                },
                "a plaintext http endpoint ships the key unencrypted");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = activitiesOptions("2024-01-02");
                    map.put("base_url", "https://user:pass@youtube.googleapis.com");
                    new YouTubeConfig(ReadonlyConfig.fromMap(map));
                },
                "userinfo is rejected");
        Assertions.assertDoesNotThrow(
                () -> {
                    Map<String, Object> map = activitiesOptions("2024-01-02");
                    map.put("base_url", "http://127.0.0.1:8080");
                    map.put("allow_insecure_url", true);
                    new YouTubeConfig(ReadonlyConfig.fromMap(map));
                },
                "the explicit test-only switch permits a mock origin");
    }

    // 24. close before admission: a transport closed before the next request starts must reject
    // the request without ever connecting. The admission fence closes the startup race where an
    // admitted caller would otherwise wait out its whole budget after the close - close runs to
    // completion before the call, so the ordering is deterministic.
    @Test
    void closedTransportRejectsNewWorkWithoutConnecting() throws Exception {
        try (DrippingHeaderServer dripping = new DrippingHeaderServer(500)) {
            Map<String, Object> map = activitiesOptions("2024-01-02");
            map.put("base_url", dripping.baseUrl());
            map.put("allow_insecure_url", true);
            map.put("retry_attempts", 0);
            map.put("request_timeout_ms", 1500);
            YouTubeHttpTransport transport =
                    new YouTubeHttpTransport(new YouTubeConfig(ReadonlyConfig.fromMap(map)));
            transport.close();
            long began = System.nanoTime();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class, () -> transport.get("/youtube/v3/activities"));
            long tookMs = (System.nanoTime() - began) / 1000000L;
            Assertions.assertTrue(error.getMessage().contains("cancelled"), error.getMessage());
            Assertions.assertTrue(
                    tookMs < 500,
                    "a request rejected at admission returns immediately, took " + tookMs + " ms");
            Assertions.assertEquals(
                    0,
                    dripping.connectionCount(),
                    "the rejected request must not touch the socket");
        }
    }

    // 25. bounded worker lifetime: repeated create/read/close cycles - one complete exchange per
    // transport, mirroring reader lifetimes across jobs - must not accumulate header workers;
    // after the last task the pool has to retire its idle threads back to zero.
    @Test
    void repeatedCyclesLeaveNoHeaderWorkersBehind() throws Exception {
        try (DrippingHeaderServer immediate = new DrippingHeaderServer(1)) {
            Map<String, Object> map = activitiesOptions("2024-01-02");
            map.put("base_url", immediate.baseUrl());
            map.put("allow_insecure_url", true);
            map.put("retry_attempts", 0);
            map.put("request_timeout_ms", 5000);
            for (int cycle = 0; cycle < 3; cycle++) {
                YouTubeHttpTransport transport =
                        new YouTubeHttpTransport(new YouTubeConfig(ReadonlyConfig.fromMap(map)));
                YouTubeHttpTransport.Response response = transport.get("/youtube/v3/activities");
                Assertions.assertEquals(200, response.status);
                transport.close();
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (!YouTubeHttpTransport.headerWorkersRetired()) {
                Assertions.assertTrue(
                        System.nanoTime() < deadline,
                        "header workers stayed alive past the keep-alive: "
                                + YouTubeHttpTransport.activeHeaderReaders()
                                + " active");
                TimeUnit.MILLISECONDS.sleep(100);
            }
        }
    }

    /** Returns once the header worker has left its task; bounded, so a stuck worker fails fast. */
    private static void assertHeaderWorkersIdle() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (YouTubeHttpTransport.activeHeaderReaders() > 0) {
            if (System.nanoTime() >= deadline) {
                Assertions.fail("the header worker did not finish after the close");
            }
            TimeUnit.MILLISECONDS.sleep(20);
        }
    }

    /**
     * A raw TCP server that accepts a connection and drips the response headers one byte every
     * {@code intervalMs} milliseconds: every read has progress (so the socket inactivity gap never
     * fires) while the header block completes only after the full drip. MockWebServer cannot
     * express this, a plain socket can.
     */
    private static final class DrippingHeaderServer implements AutoCloseable {
        private final ServerSocket server;
        private final CountDownLatch accepted = new CountDownLatch(1);
        private final AtomicInteger connections = new AtomicInteger();
        private volatile boolean open = true;

        DrippingHeaderServer(long intervalMs) throws IOException {
            server = new ServerSocket(0, 1);
            Thread feed =
                    new Thread(
                            () -> {
                                // Serve connections one at a time until closed: the close cases
                                // keep a single connection, the repeated-cycle test revisits the
                                // same origin.
                                while (open) {
                                    try (Socket socket = server.accept()) {
                                        connections.incrementAndGet();
                                        accepted.countDown();
                                        // Read the request first, like any origin does: leaving
                                        // it unread makes the server's close send a TCP RST,
                                        // and a client that pooled the connection would hand
                                        // the poisoned socket to the next cycle - observed as a
                                        // "Connection reset" on slower JDK builds.
                                        socket.setSoTimeout(5000);
                                        drainRequest(socket.getInputStream());
                                        byte[] headers =
                                                "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                                        .getBytes(StandardCharsets.US_ASCII);
                                        for (byte headerByte : headers) {
                                            if (!open) {
                                                return;
                                            }
                                            socket.getOutputStream().write(headerByte);
                                            socket.getOutputStream().flush();
                                            Thread.sleep(intervalMs);
                                        }
                                    } catch (Exception ignored) {
                                        // A client that disconnects mid-drip (a close or an
                                        // early exit) must not kill the listener: the next cycle
                                        // opens a fresh connection. The fixture's own close makes
                                        // accept fail while while (open) is already false, which
                                        // ends the loop.
                                    }
                                }
                            },
                            "youtube-dripping-header-server");
            feed.setDaemon(true);
            feed.start();
        }

        String baseUrl() {
            return "http://localhost:" + server.getLocalPort();
        }

        /** Reads one request line and its headers so the server closes without an RST. */
        private static void drainRequest(InputStream input) throws IOException {
            byte[] terminator = {'\r', '\n', '\r', '\n'};
            int matched = 0;
            int next;
            while (matched < terminator.length && (next = input.read()) != -1) {
                if ((byte) next == terminator[matched]) {
                    matched++;
                } else {
                    matched = (byte) next == terminator[0] ? 1 : 0;
                }
            }
        }

        /** Barrier for the close-during-read cases: true once the client has connected. */
        void awaitAccepted() throws InterruptedException {
            Assertions.assertTrue(
                    accepted.await(5, TimeUnit.SECONDS),
                    "the transport never connected to the mock server");
        }

        int connectionCount() {
            return connections.get();
        }

        @Override
        public void close() throws IOException {
            open = false;
            server.close();
        }
    }

    static class RecordingContext extends SingleSplitReaderContext {
        boolean noMoreElement;

        RecordingContext() {
            super(null);
        }

        @Override
        public void signalNoMoreElement() {
            noMoreElement = true;
        }
    }
}
