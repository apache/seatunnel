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
package org.apache.seatunnel.e2e.connector.facebookpages;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.facebookpages.FacebookPagesRecoveryProbe;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.seatunnel.SeaTunnelContainer;
import org.apache.seatunnel.e2e.common.util.ContainerUtil;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.MountableFile;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks all eight Graph families, independent insight pages and frozen-window recovery through
 * Zeta.
 *
 * <p>An owned TLS peer verifies exact requests, token transitions and absence of extra traffic.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class FacebookPagesIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static String trust, wrongTrust, wrongNameTrust;
    @TempDir static Path directory;
    private final ExecutorService tasks = Executors.newCachedThreadPool();
    private Engine engine;
    private Future<Container.ExecResult> peer;
    private String active;

    @BeforeAll
    void startsOnlyOwnedTlsAndEngineServices() throws Exception {
        trust = identity("trusted", FacebookPagesPeer.HOST);
        wrongTrust = identity("untrusted", FacebookPagesPeer.HOST);
        wrongNameTrust = identity("wrong-name", "unrelated.invalid");
        engine = new Engine(directory);
        engine.startUp();
        peer = tasks.submit(engine::peer);
        Awaitility.await().atMost(20, TimeUnit.SECONDS).until(() -> engine.exists("ready"));
    }

    @AfterEach
    void rejectsUnexpectedTrafficAndRestoresTheNormalCertificate() throws Exception {
        if (active != null) {
            assertFalse(engine.exists(active + ".invalid"), active);
        }
        selectIdentity("trusted");
    }

    @AfterAll
    void stopsOnlyOwnedServices() throws Exception {
        try {
            if (engine != null) {
                try {
                    if (peer != null) {
                        engine.touch("stop");
                        success(peer.get(20, TimeUnit.SECONDS));
                    }
                } finally {
                    engine.tearDown();
                }
            }
        } finally {
            tasks.shutdownNow();
        }
    }

    private static final String EXTRA =
            ",\"nullable\":null,\"nested\":{\"array\":[false,null,[1,2]]},\"amount\":123456789012345678.12345678900,\"label\":\"数据\"";

    private static final String FIRST = "2024-02-01T00:00:00Z",
            LAST = "2024-03-01T00:00:00Z",
            EXCHANGED = "synthetic-exchanged-page-token";

    @Test
    void readsEightNativeFamiliesWithSeparateInsightEdgesAndVisibleCommentReplies()
            throws Exception {
        Settings s = new Settings("all-families");
        s.resources = null;
        ObjectNode post = node("42_1"),
                video = node("v1"),
                reel = node("r1"),
                page = node("42"),
                pi = metric("42_1/post_clicks/lifetime", 1),
                pageMetric = metric("42/page_media_view/day", 2),
                vi = metric("v1/total_video_views/lifetime", 3),
                ri = metric("r1/blue_reels_play_count/lifetime", 4),
                comment = node("42_1_9"),
                rating =
                        JSON.createObjectNode()
                                .put("recommendation_type", "positive")
                                .putNull("review_text");
        comment.putObject("parent").put("id", "42_1_8");
        program(
                s.name,
                List.of(
                        edge("post_ids", null, post),
                        edge("video_ids", null, video),
                        edge("reel_ids", null, reel),
                        edge("page", null, page),
                        edge("post", null, post),
                        edge("post_insights", "42_1", pi),
                        edge("page_insights", null, pageMetric),
                        edge("video_insights", "v1", vi),
                        edge("reel_insights", "r1", ri),
                        edge("comment", "42_1", comment),
                        edge("rating", null, rating)));
        success(run(s));
        consumed(s.name, 11);
        assertRows(
                s.name,
                List.of(
                        expected("page", null, "42", page),
                        expected("post", null, "42_1", post),
                        expected("post_insights", "42_1", pi.path("id").asText(), pi),
                        expected("page_insights", null, pageMetric.path("id").asText(), pageMetric),
                        expected("video_insights", "v1", vi.path("id").asText(), vi),
                        expected("reel_insights", "r1", ri.path("id").asText(), ri),
                        expected("comment", "42_1", "42_1_9", comment),
                        expected("rating", null, null, rating)));
    }

    @Test
    void discoversHiddenParentsOnceRetainsDuplicatesAndKeepsVideoAndReelContextsDistinct()
            throws Exception {
        Settings s = new Settings("hidden-discovery");
        s.resources = "post_insights,comment";
        ObjectNode parent = node("42_1"),
                metric = metric("metric/one", 1),
                comment = node("comment-1");
        program(
                s.name,
                List.of(
                        edge("post_ids", null, parent, parent),
                        edge("post_insights", "42_1", metric, metric),
                        edge("comment", "42_1", comment, comment)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("post_insights", "42_1", "metric/one", metric),
                        expected("post_insights", "42_1", "metric/one", metric),
                        expected("comment", "42_1", "comment-1", comment),
                        expected("comment", "42_1", "comment-1", comment)));
        Settings empty = new Settings("empty-discovery");
        empty.resources = "post_insights,video_insights,reel_insights,comment";
        program(
                empty.name,
                List.of(edge("post_ids", null), edge("video_ids", null), edge("reel_ids", null)));
        success(run(empty));
        consumed(empty.name, 3);
        assertRows(empty.name, List.of());
    }

    @Test
    void followsNextOnEmptyAndShortPagesAndPaginatesInsightsIndependently() throws Exception {
        Settings s = new Settings("empty-short-next");
        ObjectNode a = node("42_1"), b = node("42_2");
        ObjectNode first = next(edge("post", null), "next+/=^#"),
                second = next(edge("post", null, a), "B");
        query(second).put("after", "next+/=^#");
        ObjectNode last = edge("post", null, b);
        query(last).put("after", "B");
        ObjectNode raw = (ObjectNode) JSON.readTree(last.path("response").asText());
        raw.putObject("paging").putObject("cursors").put("after", "terminal-cursor");
        last.put("response", raw.toString());
        program(s.name, List.of(first, second, last));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(expected("post", null, "42_1", a), expected("post", null, "42_2", b)));
        Settings insight = new Settings("insight-pages");
        insight.resources = "post_insights";
        ObjectNode m1 = metric("metric/one", 1),
                m2 = metric("metric/two", 2),
                again = edge("post_insights", "42_1", m2);
        query(again).put("after", "M");
        program(
                insight.name,
                List.of(
                        edge("post_ids", null, node("42_1")),
                        next(edge("post_insights", "42_1", m1), "M"),
                        again));
        success(run(insight));
        consumed(insight.name, 3);
        assertRows(
                insight.name,
                List.of(
                        expected("post_insights", "42_1", "metric/one", m1),
                        expected("post_insights", "42_1", "metric/two", m2)));
        Settings time = new Settings("insight-time-next");
        time.resources = "page_insights";
        ObjectNode timeFirst = edge("page_insights", null, m1);
        raw = (ObjectNode) JSON.readTree(timeFirst.path("response").asText());
        raw.putObject("paging")
                .put(
                        "next",
                        "https://graph.facebook.com/v26.0/42/insights?since=1706745600&until=1709251200&access_token=returned-link-secret");
        timeFirst.put("response", raw.toString());
        program(time.name, List.of(timeFirst));
        success(run(time));
        consumed(time.name, 1);
        assertRows(time.name, List.of(expected("page_insights", null, "metric/one", m1)));
        Settings feedTime = new Settings("feed-time-next");
        ObjectNode feedFirst = edge("post", null, a), feedLast = edge("post", null, b);
        ObjectNode feedRaw = (ObjectNode) JSON.readTree(feedFirst.path("response").asText());
        feedRaw.putObject("paging")
                .put(
                        "next",
                        "https://graph.facebook.com/v26.0/42/feed?until=1709251200&access_token=returned-link-secret");
        feedFirst.put("response", feedRaw.toString());
        query(feedLast).put("until", "1709251200");
        program(feedTime.name, List.of(feedFirst, feedLast));
        success(run(feedTime));
        consumed(feedTime.name, 2);
        assertRows(
                feedTime.name,
                List.of(expected("post", null, "42_1", a), expected("post", null, "42_2", b)));
    }

    @Test
    void slicesPageInsightsAtNinetyDaysAndKeepsDefaultPostAndHiddenDiscoveryUnfiltered()
            throws Exception {
        Settings windows = new Settings("ninety-day-windows");
        windows.resources = "page_insights";
        windows.start = "2024-01-01T00:00:00Z";
        windows.end = "2024-04-01T00:00:00Z";
        windows.period = "day";
        ObjectNode m = metric("metric/one", 1),
                first = edge("page_insights", null, m),
                second = edge("page_insights", null, m);
        query(first).put("period", "day").put("since", "1704067200").put("until", "1711843200");
        query(second).put("period", "day").put("since", "1711843200").put("until", "1711929600");
        ObjectNode adjacent = (ObjectNode) JSON.readTree(first.path("response").asText());
        adjacent.putObject("paging")
                .put(
                        "next",
                        "https://graph.facebook.com/v26.0/42/insights?since=1711843200&until=1719619200&period=day&metric=page_media_view&limit=100");
        first.put("response", adjacent.toString());
        program(windows.name, List.of(first, second));
        success(run(windows));
        consumed(windows.name, 2);
        assertRows(
                windows.name,
                List.of(
                        expectedWindow("2024-01-01T00:00:00Z", "2024-03-31T00:00:00Z", m),
                        expectedWindow("2024-03-31T00:00:00Z", "2024-04-01T00:00:00Z", m)));
        Settings cap = new Settings("window-budget");
        cap.resources = windows.resources;
        cap.start = windows.start;
        cap.end = windows.end;
        cap.windows = 1;
        fails(cap, List.of(), "max_windows");
        Settings post = new Settings("explicit-post-since");
        post.resources = "post,comment";
        post.postStart = FIRST;
        post.end = LAST;
        ObjectNode parent = node("42_1"),
                row = node("comment-1"),
                postStep = edge("post", null, parent);
        query(postStep).put("since", "1706745600").put("until", "1709251200");
        program(
                post.name,
                List.of(edge("post_ids", null, parent), postStep, edge("comment", "42_1", row)));
        success(run(post));
        consumed(post.name, 3);
        assertRows(
                post.name,
                List.of(
                        expected("post", null, "42_1", parent),
                        expected("comment", "42_1", "comment-1", row)));
    }

    @Test
    void exchangesUserTokensLazilyOnceAndNeverReusesCredentialParametersFromNextLinks()
            throws Exception {
        Settings s = new Settings("user-exchange");
        s.tokenType = "user";
        ObjectNode row = node("42_1"),
                first = next(edge("post", null, row), "A"),
                last = edge("post", null);
        first.put("credential", EXCHANGED);
        last.put("credential", EXCHANGED);
        query(last).put("after", "A");
        program(s.name, List.of(exchange(), first, last));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(expected("post", null, "42_1", row)));
        Settings missing = new Settings("exchange-missing-token");
        missing.tokenType = "user";
        fails(
                missing,
                List.of(exchange().put("response", "{\"id\":\"42\"}")),
                "Page token exchange");
        Settings wrong = new Settings("exchange-wrong-page");
        wrong.tokenType = "user";
        fails(
                wrong,
                List.of(
                        exchange()
                                .put(
                                        "response",
                                        "{\"id\":\"99\",\"access_token\":\"private-provider-message\"}")),
                "Page token exchange");
    }

    @Test
    void rejectsUnsafeNavigationCyclesWholeBadPagesAndFiniteDiscoveryBudgets() throws Exception {
        int n = 0;
        for (String link :
                List.of(
                        "http://graph.facebook.com/v26.0/42/feed?after=A",
                        "https://evil.invalid/v26.0/42/feed?after=A",
                        "https://user@graph.facebook.com/v26.0/42/feed?after=A",
                        "https://graph.facebook.com:444/v26.0/42/feed?after=A",
                        "https://graph.facebook.com/v26.0/99/feed?after=A",
                        "https://graph.facebook.com/v26.0/42/feed?after=A#fragment",
                        "https://graph.facebook.com/v26.0/42/feed?after=A&after=B",
                        "https://graph.facebook.com/v26.0/42/feed?after=A&fields=access_token",
                        "https://graph.facebook.com/v26.0/42/feed?offset=100")) {
            ObjectNode step = edge("post", null, node("42_1")),
                    raw = (ObjectNode) JSON.readTree(step.path("response").asText());
            raw.putObject("paging").put("next", link);
            step.put("response", raw.toString());
            fails(new Settings("unsafe-next-" + n++), List.of(step), "pagination");
        }
        ObjectNode first = next(edge("post", null), "A"), repeated = next(edge("post", null), "A");
        query(repeated).put("after", "A");
        fails(new Settings("cycle"), List.of(first, repeated), "cycle");
        Settings pages = new Settings("page-cap");
        pages.pages = 1;
        fails(pages, List.of(first), "max_pages_per_resource");
        for (String raw :
                List.of(
                        "[]",
                        "null",
                        "{\"data\":null}",
                        "{\"data\":{}}",
                        "{\"data\":[null]}",
                        "{\"data\":[{\"id\":\"42_1\"},{\"id\":2}]}")) {
            fails(
                    new Settings("bad-page-" + n++),
                    List.of(edge("post", null).put("response", raw)),
                    "FacebookPages");
        }
        Settings parents = new Settings("parent-cap");
        parents.resources = "comment";
        parents.parents = 1;
        fails(parents, List.of(edge("post_ids", null, node("42_1"), node("42_2"))), "max_parents");
        Settings exact = new Settings("parent-exact");
        exact.resources = "comment";
        exact.parents = 1;
        program(exact.name, List.of(edge("post_ids", null, node("42_1")), edge("comment", "42_1")));
        success(run(exact));
        consumed(exact.name, 2);
        assertRows(exact.name, List.of());
        Settings rows = new Settings("row-cap");
        rows.rows = 1;
        fails(
                rows,
                List.of(edge("post", null, node("42_1"), node("42_2"))),
                "max_rows_per_response");
        Settings fields = new Settings("native-fields");
        fields.resources = "page";
        fields.pageFields = "name,about";
        ObjectNode page = node("42"), step = edge("page", null, page);
        query(step).put("fields", "about,id,name");
        program(fields.name, List.of(step));
        success(run(fields));
        consumed(fields.name, 1);
        assertRows(fields.name, List.of(expected("page", null, "42", page)));
    }

    @Test
    void retriesNativeGraphTransientErrorsAndUsesTheMaximumBusinessRegainEstimateInMinutes()
            throws Exception {
        for (int status : List.of(200, 400)) {
            Settings s = new Settings("graph-transient-" + status);
            s.retries = 1;
            program(
                    s.name,
                    List.of(error(edge("post", null), status, 613, true), edge("post", null)));
            success(run(s));
            consumed(s.name, 2);
        }
        for (int code : List.of(10, 100, 190, 200, 283)) {
            Settings s = new Settings("permanent-graph-" + code);
            s.resources = "rating";
            s.retries = 3;
            fails(
                    s,
                    List.of(error(edge("rating", null), 400, code, false)),
                    "Graph error code " + code);
        }
        Settings advice = new Settings("business-advice");
        advice.retries = 1;
        advice.retryDelay = 2500;
        ObjectNode limited =
                error(edge("post", null), 400, 80001, false)
                        .put(
                                "X-Business-Use-Case-Usage",
                                "{\"42\":[{\"estimated_time_to_regain_access\":0.01}],\"other\":[{\"estimated_time_to_regain_access\":0.02}]}");
        program(advice.name, List.of(limited, edge("post", null)));
        success(run(advice));
        consumed(advice.name, 2);
        delayAtLeast(advice.name, 1200);
        Settings huge = new Settings("business-over-cap");
        huge.retries = 3;
        fails(
                huge,
                List.of(
                        error(edge("post", null), 400, 80001, false)
                                .put(
                                        "X-Business-Use-Case-Usage",
                                        "{\"42\":[{\"estimated_time_to_regain_access\":999999999}]}")),
                "retry delay exceeds");
        Settings ambiguous = new Settings("business-duplicate");
        ambiguous.retries = 3;
        ObjectNode duplicate = error(edge("post", null), 400, 80001, false);
        duplicate.putArray("X-Business-Use-Case-Usage").add("{}").add("{}");
        fails(ambiguous, List.of(duplicate), "ambiguous native usage");
    }

    @Test
    void validatesNativeOptionsBeforeSendingEitherTokenKind() throws Exception {
        int n = 0;
        for (String id :
                List.of("", ".", "..", "https://42", "42/other", "42?fields=x", "42@evil")) {
            Settings s = new Settings("bad-id-" + n++);
            s.pageId = id;
            fails(s, List.of(), "page_id");
        }
        for (String version : List.of("26", "v0.0", "v26.1", "v26.0/evil")) {
            Settings s = new Settings("bad-version-" + n++);
            s.version = version;
            fails(s, List.of(), "api_version");
        }
        Settings type = new Settings("bad-token-type");
        type.tokenType = "automatic";
        fails(type, List.of(), "token_type");
        for (String resource : List.of("post_ids", "unknown", "post,post", "")) {
            Settings s = new Settings("bad-resource-" + n++);
            s.resources = resource;
            fails(s, List.of(), "resources");
        }
        for (String names : List.of("name,name", "name&access_token=x", "name{access_token}", "")) {
            Settings s = new Settings("bad-fields-" + n++);
            s.pageFields = names;
            fails(s, List.of(), "page_fields");
        }
        Settings badDate = new Settings("bad-date");
        badDate.start = "2024-02-30T00:00:00Z";
        fails(badDate, List.of(), "start_date");
        Settings reversed = new Settings("reverse-window");
        reversed.start = LAST;
        reversed.end = FIRST;
        fails(reversed, List.of(), "end_date");
        Settings orphanEnd = new Settings("end-without-start");
        orphanEnd.end = LAST;
        fails(orphanEnd, List.of(), "end_date");
        Settings period = new Settings("bad-period");
        period.period = "minute";
        fails(period, List.of(), "page_insights_period");
        for (String key :
                List.of(
                        "page_size",
                        "max_pages_per_resource",
                        "max_parents",
                        "max_windows",
                        "max_rows_per_response",
                        "max_response_bytes",
                        "connect_timeout_ms",
                        "request_timeout_ms",
                        "operation_timeout_ms",
                        "max_retry_delay_ms")) {
            Settings s = new Settings("bad-option-" + key);
            s.override = key;
            s.overrideValue = 0;
            fails(s, List.of(), key);
        }
        Settings empty = new Settings("empty-token");
        empty.override = "access_token";
        empty.overrideValue = "";
        fails(empty, List.of(), "access_token");
    }

    @Test
    void retriesOnlyEligibleGetsAndBoundsAdviceWithoutExposingCredentialsOrBodies()
            throws Exception {
        for (int status : List.of(408, 429, 500, 502, 503, 504)) {
            Settings s = new Settings("retry-" + status);
            s.retries = 1;
            program(
                    s.name,
                    List.of(
                            edge("post", null).put("status", status).put("Retry-After", "1"),
                            edge("post", null)));
            success(run(s));
            consumed(s.name, 2);
            delayAtLeast(s.name, 1000);
        }
        for (int status : List.of(401, 403, 404)) {
            Settings s = new Settings("permanent-" + status);
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            edge("post", null)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        Settings huge = new Settings("huge-advice");
        huge.retries = 3;
        fails(
                huge,
                List.of(edge("post", null).put("status", 429).put("Retry-After", "99999")),
                "retry delay exceeds");
        Settings disconnected = new Settings("disconnect");
        disconnected.retries = 1;
        program(
                disconnected.name,
                List.of(edge("post", null).put("mode", "disconnect"), edge("post", null)));
        success(run(disconnected));
        consumed(disconnected.name, 2);
        fails(
                new Settings("redirect"),
                List.of(edge("post", null).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void boundsWireDecodedJsonUtf8MediaAndInvalidSuccessfulResponsesWithoutReplay()
            throws Exception {
        String empty = edge("post", null).path("response").asText(),
                exact = empty + " ".repeat(1024 - empty.getBytes(StandardCharsets.UTF_8).length);
        for (String mode : List.of("json", "gzip")) {
            Settings s = new Settings("exact-" + mode);
            s.bytes = 1024;
            program(s.name, List.of(edge("post", null).put("response", exact).put("mode", mode)));
            success(run(s));
            consumed(s.name, 1);
            Settings over = new Settings("over-" + mode);
            over.bytes = 1024;
            over.retries = 3;
            fails(
                    over,
                    List.of(edge("post", null).put("response", exact + " ").put("mode", mode)),
                    "max_response_bytes");
        }
        for (boolean chunked : List.of(false, true)) {
            Settings s = new Settings("stored-" + chunked);
            s.bytes = 1024;
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            edge("post", null)
                                    .put("response", exact)
                                    .put("mode", "stored_gzip")
                                    .put("chunked", chunked)),
                    "wire response exceeds");
        }
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings s = new Settings("gzip-" + mode);
            s.retries = 3;
            fails(s, List.of(edge("post", null).put("mode", mode)), "FacebookPages");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1"))
            fails(
                    new Settings("mime-" + mime.length()),
                    List.of(edge("post", null).put("mime", mime)),
                    "FacebookPages");
        fails(
                new Settings("utf8"),
                List.of(
                        edge("post", null)
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "UTF-8");
        for (String raw : List.of("{\"clients\":[],\"clients\":[]}", empty + " {}"))
            fails(
                    new Settings("json-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(edge("post", null).put("response", raw)),
                    "JSON");
        fails(
                new Settings("depth"),
                List.of(
                        edge("post", null)
                                .put(
                                        "response",
                                        "{\"members\":[],\"nested\":"
                                                + "[".repeat(95)
                                                + "0"
                                                + "]".repeat(95)
                                                + "}")),
                "JSON");
    }

    @Test
    void verifiesTlsAndClosesActiveSocketsBeforeCancellationAndDeadlineCleanup() throws Exception {
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings wrong = new Settings("wrong-name");
        wrong.trust = wrongNameTrust;
        fails(wrong, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
        Settings s = new Settings("cancel");
        program(s.name, List.of(edge("post", null).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> engine.executeJob(s, id));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".disconnect"));
        } finally {
            engine.touch(s.name + ".release");
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, 1);
        assertRows(s.name, List.of());
        Settings headers = new Settings("header-deadline");
        headers.timeout = 1000;
        headers.operation = 1000;
        fails(headers, List.of(edge("post", null).put("delay_ms", 2500)), "deadline");
        Settings body = new Settings("body-deadline");
        body.timeout = 1000;
        body.operation = 1000;
        try {
            fails(body, List.of(edge("post", null).put("mode", "trickle")), "deadline");
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(body.name + ".disconnect"));
        } finally {
            engine.touch(body.name + ".release");
        }
    }

    @Test
    void restoresAnInFlightUserExchangeAndCommittedDiscoveryWithoutLeakingTokensIntoState()
            throws Exception {
        Settings user = new Settings("save-user");
        user.tokenType = "user";
        ObjectNode row = node("42_1"),
                pending =
                        edge("post", null, row).put("credential", EXCHANGED).put("mode", "partial");
        String id = saveBlocked(user, List.of(exchange(), pending));
        assertRows(user.name, List.of());
        ObjectNode restored = edge("post", null, row).put("credential", EXCHANGED);
        // Each peer script owns its request cursor and journal.
        String restoredUser = user.name + "-restore";
        program(restoredUser, List.of(exchange(), restored));
        success(engine.restoreJob(user, id));
        consumed(restoredUser, 2);
        assertRows(user.name, List.of(expected("post", null, "42_1", row)));
        Settings discovered = new Settings("save-discovery");
        discovered.resources = "comment";
        ObjectNode comment = node("comment-1");
        id =
                saveBlocked(
                        discovered,
                        List.of(
                                edge("post_ids", null, row),
                                edge("comment", "42_1", comment).put("mode", "partial")));
        assertRows(discovered.name, List.of());
        String restoredDiscovery = discovered.name + "-restore";
        program(restoredDiscovery, List.of(edge("comment", "42_1", comment)));
        success(engine.restoreJob(discovered, id));
        consumed(restoredDiscovery, 1);
        assertRows(discovered.name, List.of(expected("comment", "42_1", "comment-1", comment)));
    }

    @Test
    void restoresTheNativeCursorAndNextNinetyDayWindowWithoutReplayingCommittedOutput()
            throws Exception {
        Settings s = new Settings("save-cursor");
        ObjectNode a = node("42_1"), b = node("42_2"), blocked = edge("post", null, b);
        query(blocked).put("after", "A");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                next(edge("post", null, a), "A"),
                                blocked.deepCopy().put("mode", "partial")));
        assertRows(s.name, List.of(expected("post", null, "42_1", a)));
        String restoredCursor = s.name + "-restore";
        program(restoredCursor, List.of(blocked));
        success(engine.restoreJob(s, id));
        consumed(restoredCursor, 1);
        assertRows(
                s.name,
                List.of(expected("post", null, "42_1", a), expected("post", null, "42_2", b)));
        Settings w = new Settings("save-window");
        w.resources = "page_insights";
        w.start = "2024-01-01T00:00:00Z";
        w.end = "2024-04-01T00:00:00Z";
        ObjectNode m = metric("metric/one", 1),
                first = edge("page_insights", null, m),
                second = edge("page_insights", null, m);
        query(first).put("since", "1704067200").put("until", "1711843200");
        query(second).put("since", "1711843200").put("until", "1711929600");
        id = saveBlocked(w, List.of(first, second.deepCopy().put("mode", "partial")));
        assertRows(w.name, List.of(expectedWindow(w.start, "2024-03-31T00:00:00Z", m)));
        String restoredWindow = w.name + "-restore";
        program(restoredWindow, List.of(second));
        success(engine.restoreJob(w, id));
        consumed(restoredWindow, 1);
        assertRows(
                w.name,
                List.of(
                        expectedWindow(w.start, "2024-03-31T00:00:00Z", m),
                        expectedWindow("2024-03-31T00:00:00Z", w.end, m)));
    }

    @Test
    void restoresTerminalEngineStateWithoutAnotherGraphRequest() throws Exception {
        Settings s = new Settings("save-terminal");
        s.config = "/facebookpages-terminal.conf";
        ObjectNode row = node("42_1");
        program(s.name, List.of(edge("post", null, row)));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> engine.executeJob(s, id));
        try {
            Awaitility.await()
                    .atMost(45, TimeUnit.SECONDS)
                    .failFast(
                            () -> {
                                if (running.isDone()) {
                                    Container.ExecResult result = running.get();
                                    assertEquals(
                                            0,
                                            result.getExitCode(),
                                            () ->
                                                    result.getStderr()
                                                            .replace(
                                                                    FacebookPagesPeer.SECRET,
                                                                    "[redacted]")
                                                            .replace(EXCHANGED, "[redacted]"));
                                    throw new AssertionError(
                                            "Facebook Pages terminal job finished before producing the expected output");
                                }
                            })
                    .until(() -> engine.rows(s.name).size() == 1);
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected("post", null, "42_1", row)));
        String restoredTerminal = s.name + "-restore";
        program(restoredTerminal, List.of());
        Future<Container.ExecResult> restored = tasks.submit(() -> engine.restoreJob(s, id));
        try {
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(45, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            success(engine.cancelJob(id));
            restored.get(30, TimeUnit.SECONDS);
        } finally {
            if (!restored.isDone()) {
                engine.cancelJob(id);
                restored.cancel(true);
            }
        }
        consumed(restoredTerminal, 0);
        assertRows(s.name, List.of(expected("post", null, "42_1", row)));
    }

    @Test
    void exercisesPartialPostCommentInsightAndFrozenWindowRecoveryWithCompleteResponseDigests()
            throws Exception {
        for (String mode :
                List.of(
                        "post",
                        "comment",
                        "insight",
                        "changed-prefix",
                        "changed-suffix",
                        "changed-order",
                        "changed-length",
                        "reordered-object",
                        "frozen-upper",
                        "zero")) {
            Settings s = new Settings("probe-" + mode);
            List<ObjectNode> steps = new ArrayList<>();
            boolean comment = mode.equals("comment"),
                    insight = mode.equals("insight"),
                    window = mode.equals("frozen-upper");
            String
                    family =
                            comment
                                    ? "comment"
                                    : insight ? "post_insights" : window ? "page_insights" : "post",
                    parent = comment || insight ? "42_1" : null;
            if (!mode.equals("zero")) {
                if (comment || insight) steps.add(edge("post_ids", null, node("42_1")));
                JsonNode[] rows = new JsonNode[5];
                for (int i = 0; i < 5; i++)
                    rows[i] =
                            insight || window
                                    ? metric("metric/" + (i + 1), i + 1)
                                    : node("record-" + (i + 1));
                ObjectNode before = edge(family, parent, rows);
                if (window) query(before).put("since", "1706745600").put("until", "1709251200");
                steps.add(before);
                JsonNode[] after = new JsonNode[mode.equals("changed-length") ? 6 : 5];
                for (int i = 0; i < 5; i++) after[i] = rows[i].deepCopy();
                if (mode.equals("changed-prefix")) ((ObjectNode) after[0]).put("marker", "changed");
                if (mode.equals("changed-suffix")) ((ObjectNode) after[4]).put("marker", "changed");
                if (mode.equals("changed-order")) {
                    JsonNode swap = after[0];
                    after[0] = after[1];
                    after[1] = swap;
                }
                if (mode.equals("changed-length")) after[5] = node("record-6");
                if (mode.equals("reordered-object")) {
                    ObjectNode reordered =
                            JSON.createObjectNode()
                                    .put("marker", "synthetic-response-record")
                                    .put("id", "record-1");
                    reordered.setAll((ObjectNode) after[0]);
                    after[0] = reordered;
                }
                ObjectNode replay = edge(family, parent, after);
                if (window) query(replay).put("since", "1706745600").put("until", "1709251200");
                steps.add(replay);
            }
            program(s.name, steps);
            success(engine.probe(mode));
            consumed(s.name, steps.size());
        }
    }

    private static ObjectNode node(String id) throws Exception {
        ObjectNode node =
                (ObjectNode)
                        JSON.readTree(
                                "{\"marker\":\"synthetic-response-record\",\"nullable\":null,\"nested\":{\"array\":[false,null,[1,2]]},\"amount\":123456789012345678.12345678900,\"label\":\"数据\"}");
        node.put("id", id);
        return node;
    }

    private static ObjectNode metric(String id, int value) {
        ObjectNode node =
                JSON.createObjectNode()
                        .put("id", id)
                        .put("name", "native_metric")
                        .put("period", "lifetime")
                        .put("marker", "synthetic-response-record");
        node.putArray("values")
                .addObject()
                .put("value", value)
                .put("end_time", "2024-02-29T00:00:00+0000");
        return node;
    }

    private static ObjectNode query(ObjectNode step) {
        return (ObjectNode) step.path("query");
    }

    private static ObjectNode edge(String family, String parent, JsonNode... records) {
        String path = "/v26.0/" + (parent == null ? "42" : parent);
        ObjectNode q = JSON.createObjectNode();
        switch (family) {
            case "page":
                q.put("fields", "id,name");
                break;
            case "post_ids":
                path += "/feed";
                q.put("fields", "id");
                break;
            case "video_ids":
                path += "/videos";
                q.put("fields", "id");
                break;
            case "reel_ids":
                path += "/video_reels";
                q.put("fields", "id");
                break;
            case "post":
                path += "/feed";
                q.put("fields", "created_time,id,message,updated_time");
                break;
            case "post_insights":
                path += "/insights";
                q.put("metric", "post_clicks");
                break;
            case "page_insights":
                path += "/insights";
                q.put("metric", "page_media_view");
                break;
            case "video_insights":
                path += "/video_insights";
                q.put("metric", "total_video_views");
                break;
            case "reel_insights":
                path += "/video_insights";
                q.put("metric", "blue_reels_play_count");
                break;
            case "comment":
                path += "/comments";
                q.put("filter", "stream")
                        .put(
                                "fields",
                                "id,message,created_time,from,like_count,comment_count,parent,is_hidden,is_private,can_comment,user_likes,permalink_url,attachment");
                break;
            case "rating":
                path += "/ratings";
                q.put(
                        "fields",
                        "created_time,has_rating,has_review,rating,recommendation_type,review_text,reviewer");
                break;
            default:
                throw new IllegalArgumentException(family);
        }
        if (!family.equals("page")) q.put("limit", "100");
        JsonNode response;
        if (family.equals("page")) response = records[0];
        else {
            ObjectNode root = JSON.createObjectNode();
            ArrayNode array = root.putArray("data");
            for (JsonNode record : records) array.add(record);
            response = root;
        }
        ObjectNode step =
                JSON.createObjectNode().put("path", path).put("response", response.toString());
        step.set("query", q);
        return step;
    }

    private static ObjectNode next(ObjectNode step, String after) throws Exception {
        ObjectNode root = (ObjectNode) JSON.readTree(step.path("response").asText());
        ObjectNode paging = root.putObject("paging");
        paging.put(
                "next",
                "https://graph.facebook.com"
                        + step.path("path").asText()
                        + "?after="
                        + java.net.URLEncoder.encode(after, StandardCharsets.UTF_8)
                        + "&access_token=returned-link-secret");
        paging.putObject("cursors").put("after", after);
        step.put("response", root.toString());
        return step;
    }

    private static ObjectNode exchange() {
        ObjectNode step =
                JSON.createObjectNode()
                        .put("path", "/v26.0/42")
                        .put("response", "{\"id\":\"42\",\"access_token\":\"" + EXCHANGED + "\"}");
        step.putObject("query").put("fields", "access_token");
        return step;
    }

    private static ObjectNode error(ObjectNode step, int status, int code, boolean transientError) {
        ObjectNode root = JSON.createObjectNode();
        root.putObject("error")
                .put("code", code)
                .put("is_transient", transientError)
                .put("message", "private-provider-message");
        step.put("status", status).put("response", root.toString());
        return step;
    }

    private static ObjectNode expected(
            String family, String parent, String identity, JsonNode raw) {
        ObjectNode row = JSON.createObjectNode().put("resource", family).put("page_id", "42");
        if (parent == null) row.putNull("parent_id");
        else row.put("parent_id", parent);
        if (identity == null) row.putNull("record_id");
        else row.put("record_id", identity);
        row.putNull("window_start").putNull("window_end");
        row.set("record", raw);
        return row;
    }

    private static JsonNode expectedWindow(String start, String end, JsonNode raw) {
        return expected("page_insights", null, raw.path("id").asText(), raw)
                .put("window_start", start)
                .put("window_end", end);
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> engine.executeJob(s, id));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            long baseline = engine.getCompletedCheckpointCount(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.getCompletedCheckpointCount(id) > baseline);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            engine.touch(s.name + ".release");
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, steps.size());
        return id;
    }

    private void delayAtLeast(String name, long millis) throws Exception {
        List<String> times = engine.lines(name + ".times");
        assertTrue(
                Long.parseLong(times.get(1)) - Long.parseLong(times.get(0)) >= millis,
                times.toString());
    }

    private void assertRows(String name, List<JsonNode> expected) throws Exception {
        Map<JsonNode, Integer> actual = new HashMap<>(), wanted = new HashMap<>();
        for (String line : engine.rows(name)) {
            JsonNode parsed = JSON.readTree(line);
            assertTrue(parsed.isObject() && parsed.size() == 7, line);
            assertTrue(parsed.path("record").isTextual(), line);
            ObjectNode row = (ObjectNode) parsed;
            row.set("record", JSON.readTree(parsed.path("record").textValue()));
            actual.merge(row, 1, Integer::sum);
        }
        expected.forEach(row -> wanted.merge(row, 1, Integer::sum));
        assertEquals(wanted, actual, name);
    }

    private void program(String name, List<ObjectNode> steps) throws Exception {
        ArrayNode script = JSON.createArrayNode();
        steps.forEach(script::add);
        Path file = Files.createTempFile(directory, "script-", ".json");
        Files.writeString(file, script.toString());
        engine.install(file, name + ".json");
        Path selected = Files.createTempFile(directory, "active-", ".txt");
        Files.writeString(selected, name);
        engine.install(selected, "active");
        active = name;
    }

    private void selectIdentity(String identity) throws Exception {
        if (identity.equals("trusted") && !engine.exists("identity")) {
            return;
        }
        Path selected = Files.createTempFile(directory, "identity-", ".txt");
        Files.writeString(selected, identity);
        engine.install(selected, "identity");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.lines("identity-ready").equals(List.of(identity)));
    }

    private void consumed(String name, int count) throws Exception {
        assertFalse(engine.exists(name + ".invalid"), name);
        assertEquals(count, engine.lines(name + ".requests").size(), name);
    }

    private Container.ExecResult run(Settings settings) throws Exception {
        return engine.executeJob(settings, jobId());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(FacebookPagesPeer.SECRET), "native API key leaked");
        assertFalse(output.contains(EXCHANGED), "exchanged token leaked");
        assertFalse(output.contains("private-provider-message"), "provider payload leaked");
        consumed(settings.name, steps.size());
        assertRows(settings.name, List.of());
    }

    private static String jobId() {
        return Long.toString(
                ThreadLocalRandom.current().nextLong(1_000_000_000_000L, 9_000_000_000_000L));
    }

    private static void success(Container.ExecResult result) {
        assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
    }

    private static String identity(String name, String hostname) throws Exception {
        Path store = directory.resolve(name + ".p12");
        Process keytool =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "keytool")
                                        .toString(),
                                "-genkeypair",
                                "-alias",
                                "api",
                                "-keyalg",
                                "RSA",
                                "-keysize",
                                "2048",
                                "-validity",
                                "7",
                                "-dname",
                                "CN=" + hostname.split(",")[0],
                                "-ext",
                                "SAN=dns:" + hostname,
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                store.toString(),
                                "-storepass",
                                FacebookPagesPeer.PASSWORD,
                                "-keypass",
                                FacebookPagesPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, FacebookPagesPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return Files.readString(directory.resolve(name + ".pem"));
    }

    /**
     * Supplies Graph fields/metrics, token kinds and bounded native navigation settings.
     *
     * <p>Synthetic API keys stay in argv JSON values and are never interpolated into a shell
     * command.
     */
    private static final class Settings {
        final String name;
        String resources = "post",
                trust = FacebookPagesIT.trust,
                config = "/facebookpages.conf",
                start,
                end,
                postStart,
                tokenType = "page",
                version = "v26.0",
                pageId = "42",
                period,
                override,
                pageFields = "id,name",
                postFields = "id,message,created_time,updated_time",
                pageMetrics = "page_media_view",
                postMetrics = "post_clicks",
                videoMetrics = "total_video_views",
                reelMetrics = "blue_reels_play_count";
        Object overrideValue;
        int pageSize = 100,
                pages = 10000,
                parents = 10000,
                windows = 10000,
                rows = 20000,
                bytes = 16777216,
                connect = 10000,
                timeout = 30000,
                operation = 120000,
                retries = 0,
                retryDelay = 60000;

        Settings(String name) {
            this.name = name;
        }

        String file() {
            return config;
        }

        ObjectNode sourceConfig() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("plugin_name", "FacebookPages")
                            .put("parallelism", 1)
                            .put("plugin_output", "facebookpages_rows")
                            .put("access_token", FacebookPagesPeer.SECRET)
                            .put("page_id", pageId)
                            .put("token_type", tokenType)
                            .put("api_version", version)
                            .put("tls_trust_certificate", trust)
                            .put("page_size", pageSize)
                            .put("max_pages_per_resource", pages)
                            .put("max_parents", parents)
                            .put("max_windows", windows)
                            .put("max_rows_per_response", rows)
                            .put("max_response_bytes", bytes)
                            .put("connect_timeout_ms", connect)
                            .put("request_timeout_ms", timeout)
                            .put("operation_timeout_ms", operation)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", retryDelay);
            if (start != null) source.put("start_date", start);
            if (end != null) source.put("end_date", end);
            if (postStart != null) source.put("post_start_date", postStart);
            if (period != null) source.put("page_insights_period", period);
            list(source, "resources", resources);
            list(source, "page_fields", pageFields);
            list(source, "post_fields", postFields);
            list(source, "page_insights_metrics", pageMetrics);
            list(source, "post_insights_metrics", postMetrics);
            list(source, "video_insights_metrics", videoMetrics);
            list(source, "reel_insights_metrics", reelMetrics);
            if (override != null) {
                if (overrideValue instanceof Integer) source.put(override, (Integer) overrideValue);
                else source.put(override, (String) overrideValue);
            }
            return source;
        }

        private static void list(ObjectNode source, String key, String values) {
            if (values != null) {
                ArrayNode list = source.putArray(key);
                for (String value : values.split(",")) list.add(value);
            }
        }
    }
    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/facebookpages-peer";
        private final Path fixtures;
        private final HttpClient checkpoints =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        private Engine(Path fixtures) {
            this.fixtures = fixtures;
        }

        /**
         * Passes entry-point variables as argv rather than a logged shell command.
         *
         * <p>This also preserves reserved characters in test credentials and timestamp options.
         */
        @Override
        protected Container.ExecResult executeCommand(
                GenericContainer<?> container, List<String> command)
                throws IOException, InterruptedException {
            return container.execInContainer(command.toArray(new String[0]));
        }

        /**
         * Stages only the owned peer, certificates and existing shaded JSON libraries.
         *
         * <p>The production API alias resolves to loopback only inside this container.
         */
        @Override
        protected void executeExtraCommands(GenericContainer<?> container)
                throws IOException, InterruptedException {
            super.executeExtraCommands(container);
            container.withExtraHost(FacebookPagesPeer.HOST, "127.0.0.1");
            container.withExtraHost("facebookpages-trap.invalid", "127.0.0.1");
            for (String name :
                    List.of(
                            "trusted.p12",
                            "wrong-name.p12",
                            "trusted.pem",
                            "untrusted.pem",
                            "wrong-name.pem")) {
                container.withCopyFileToContainer(
                        MountableFile.forHostPath(fixtures.resolve(name)), PEER + "/" + name);
            }
            try {
                stage(container, FacebookPagesPeer.class);
                stage(container, FacebookPagesRecoveryProbe.class);
                Set<Path> jars = new HashSet<>();
                for (Class<?> type :
                        List.of(ObjectMapper.class, JsonFactory.class, JsonProperty.class)) {
                    Path jar =
                            Path.of(
                                    type.getProtectionDomain()
                                            .getCodeSource()
                                            .getLocation()
                                            .toURI());
                    if (jars.add(jar)) {
                        container.withCopyFileToContainer(
                                MountableFile.forHostPath(jar),
                                PEER + "/libs/" + jar.getFileName());
                    }
                }
            } catch (URISyntaxException failure) {
                throw new IOException("Cannot stage the Java FacebookPages fixture", failure);
            }
        }

        private static void stage(GenericContainer<?> container, Class<?> type)
                throws IOException, URISyntaxException {
            Path folder = Path.of(type.getResource("").toURI());
            try (DirectoryStream<Path> files =
                    Files.newDirectoryStream(folder, type.getSimpleName() + "*.class")) {
                for (Path file : files) {
                    container.withCopyFileToContainer(
                            MountableFile.forHostPath(file),
                            PEER
                                    + "/classes/"
                                    + type.getPackage().getName().replace('.', '/')
                                    + "/"
                                    + file.getFileName());
                }
            }
        }

        private Container.ExecResult peer() throws Exception {
            return server.execInContainer(
                    "java",
                    "-cp",
                    PEER + "/classes:" + PEER + "/libs/*",
                    FacebookPagesPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult executeJob(Settings settings, String jobId)
                throws IOException, InterruptedException {
            return runJob(settings, jobId, false);
        }

        private Container.ExecResult restoreJob(Settings settings, String jobId)
                throws IOException, InterruptedException {
            return runJob(settings, jobId, true);
        }

        private Container.ExecResult runJob(Settings settings, String jobId, boolean restore)
                throws IOException, InterruptedException {
            Path template = ContainerUtil.getResourcesFile(settings.file()).toPath();
            String configText =
                    Files.readString(template)
                            .replace(
                                    "FacebookPages {}", "FacebookPages " + settings.sourceConfig());
            // Jar discovery reads the config from the test resources before SeaTunnel applies CLI
            // variables.
            Path config = Files.createTempFile(template.getParent(), "facebookpages-", ".conf");
            try {
                Files.writeString(config, configText);
                String file = "/" + config.getFileName();
                String output = "api.output=" + settings.name;
                return restore
                        ? super.restoreJob(file, jobId, output)
                        : super.executeJob(file, jobId, output);
            } finally {
                Files.deleteIfExists(config);
            }
        }

        private Container.ExecResult probe(String mode) throws Exception {
            File module =
                    Path.of(ContainerUtil.PROJECT_ROOT_PATH, getConnectorModulePath()).toFile();
            for (File jar :
                    ContainerUtil.getConnectorFiles(
                            module,
                            Set.of("connector-http-facebookpages"),
                            getConnectorNamePrefix())) {
                server.copyFileToContainer(
                        MountableFile.forHostPath(jar.getAbsolutePath()),
                        SEATUNNEL_HOME + "/connectors/" + jar.getName());
            }
            return server.execInContainer(
                    "java",
                    "-cp",
                    PEER
                            + "/classes:"
                            + PEER
                            + "/libs/*:"
                            + SEATUNNEL_HOME
                            + "starter/"
                            + getStartModuleName()
                            + ".jar:/tmp/seatunnel/lib/*:/tmp/seatunnel/connectors/*",
                    FacebookPagesRecoveryProbe.class.getName(),
                    PEER + "/trusted.pem",
                    mode);
        }

        private void install(Path file, String name) {
            server.copyFileToContainer(MountableFile.forHostPath(file), PEER + "/" + name);
        }

        private void touch(String name) throws Exception {
            success(server.execInContainer("touch", PEER + "/" + name));
        }

        private boolean exists(String name) throws Exception {
            return server.execInContainer("test", "-f", PEER + "/" + name).getExitCode() == 0;
        }

        private List<String> lines(String name) throws Exception {
            if (!exists(name)) {
                return Collections.emptyList();
            }
            Container.ExecResult result = server.execInContainer("cat", PEER + "/" + name);
            success(result);
            return linesOf(result.getStdout());
        }

        private List<String> rows(String name) throws Exception {
            String path = "/tmp/seatunnel_mnt/facebookpages-" + name;
            Container.ExecResult result =
                    server.execInContainer(
                            "sh",
                            "-c",
                            "if [ -d "
                                    + path
                                    + " ]; then find "
                                    + path
                                    + " -maxdepth 1 -type f -name 'receipt_*' -exec sh -c 'for f do cat \"$f\"; printf \"\\n\"; done' sh {} +; fi");
            success(result);
            return linesOf(result.getStdout());
        }

        private long completedAcrossPipelines(String id) throws Exception {
            URI uri =
                    new URI(
                            "http",
                            null,
                            server.getHost(),
                            server.getMappedPort(8080),
                            "/jobs/checkpoints/" + id,
                            null,
                            null);
            HttpResponse<String> response =
                    checkpoints.send(
                            HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5)).build(),
                            BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                return 0L;
            }
            long completed = 0L;
            for (JsonNode pipeline : JSON.readTree(response.body()).path("pipelines")) {
                completed += pipeline.path("counts").path("completed").asLong();
            }
            return completed;
        }

        private static List<String> linesOf(String output) {
            List<String> result = new ArrayList<>();
            for (String line : output.split("\\R")) {
                if (!line.isBlank()) {
                    result.add(line);
                }
            }
            return result;
        }
    }
}
