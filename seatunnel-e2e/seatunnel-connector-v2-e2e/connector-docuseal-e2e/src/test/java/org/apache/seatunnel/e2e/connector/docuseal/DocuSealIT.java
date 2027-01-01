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
package org.apache.seatunnel.e2e.connector.docuseal;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.docuseal.DocuSealRecoveryProbe;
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
import java.time.OffsetDateTime;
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
 * Verifies native DocuSeal exports through the real Java 11 Zeta engine.
 *
 * <p>Independent TLS fixtures verify raw authentication, native keyset traversal and half-open
 * update windows and fingerprinted page recovery without contacting a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DocuSealIT extends TestSuiteBase {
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
        trust = identity("trusted", DocuSealPeer.HOST);
        wrongTrust = identity("untrusted", DocuSealPeer.HOST);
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

    private static final String FIRST = "2024-02-29T00:00:00Z", LAST = "2024-03-01T00:00:00Z";
    private static final String EXTRA =
            ",\"nullable\":null,\"nested\":{\"array\":[false,null,[1,2]]},\"amount\":123456789012345678.12345678900,\"label\":\"数据\"";

    @Test
    void readsAllThreeDefaultResourcesWithNativeTokenAndUnprojectedPrecision() throws Exception {
        Settings s = new Settings("all-three");
        s.resources = null;
        String submission = row("9007199254740993", FIRST, EXTRA),
                template = row("9223372036854775807", FIRST, EXTRA),
                submitter = row("1", FIRST, EXTRA);
        program(
                s.name,
                List.of(
                        page("submissions", null, "9007199254740993", s.page, submission),
                        page("submissions", "9007199254740993", null, s.page),
                        page("templates", null, "9223372036854775807", s.page, template),
                        page("templates", "9223372036854775807", null, s.page),
                        page("submitters", null, "1", s.page, submitter),
                        page("submitters", "1", null, s.page)));
        success(run(s));
        consumed(s.name, 6);
        assertRows(
                s.name,
                List.of(
                        expected("submissions", submission),
                        expected("templates", template),
                        expected("submitters", submitter)));
    }

    @Test
    void usesCloudRootAndTrailingOnPremPrefixesAtTheExactNativeHundredRowLimit() throws Exception {
        Settings cloud = new Settings("cloud-root-hundred");
        cloud.url = "https://" + DocuSealPeer.HOST;
        cloud.page = 100;
        List<String> rows = new ArrayList<>();
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 1; i <= 100; i++) {
            String raw = row(Integer.toString(i), FIRST, EXTRA);
            rows.add(raw);
            wanted.add(expected("submissions", raw));
        }
        String last = row("101", FIRST, EXTRA);
        wanted.add(expected("submissions", last));
        program(
                cloud.name,
                List.of(
                        page("submissions", null, "100", 100, rows.toArray(new String[0]))
                                .put("path", "/submissions"),
                        page("submissions", "100", "101", 100, last).put("path", "/submissions"),
                        page("submissions", "101", null, 100).put("path", "/submissions")));
        success(run(cloud));
        consumed(cloud.name, 3);
        assertRows(cloud.name, wanted);
        Settings trailing = new Settings("onprem-trailing");
        trailing.url = "https://" + DocuSealPeer.HOST + "/api/";
        program(trailing.name, List.of(page("submissions", null, null, 10, last)));
        success(run(trailing));
        consumed(trailing.name, 1);
        assertRows(trailing.name, List.of(expected("submissions", last)));
        Settings over = new Settings("native-page-101");
        over.page = 101;
        fails(over, List.of(), "page_size");
    }

    @Test
    void followsDescendingNativeShortPagesUntilAnExplicitEmptyTerminalPage() throws Exception {
        Settings s = new Settings("descending-short");
        s.page = 4;
        String a = row("9", FIRST, EXTRA), b = row("7", FIRST, EXTRA), c = row("2", FIRST, EXTRA);
        program(
                s.name,
                List.of(
                        page("submissions", null, "7", 4, a, b),
                        page("submissions", "7", "2", 4, c),
                        page("submissions", "2", null, 4)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("submissions", a),
                        expected("submissions", b),
                        expected("submissions", c)));
    }

    @Test
    void alsoFollowsAscendingProviderCursorsWithoutConvertingInt64IdsThroughDouble()
            throws Exception {
        Settings s = new Settings("ascending-int64");
        s.page = 3;
        String a = row("9007199254740993", FIRST, EXTRA),
                b = row("9007199254740995", FIRST, EXTRA),
                c = row("9223372036854775807", FIRST, EXTRA);
        program(
                s.name,
                List.of(
                        page("submissions", null, "9007199254740995", 3, a, b),
                        page("submissions", "9007199254740995", "9223372036854775807", 3, c),
                        page("submissions", "9223372036854775807", null, 3)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("submissions", a),
                        expected("submissions", b),
                        expected("submissions", c)));
    }

    @Test
    void keepsAdvancingAcrossValidEmptyPagesWithoutLosingEitherTraversalDirection()
            throws Exception {
        int i = 0;
        for (boolean descending : List.of(false, true)) {
            Settings s = new Settings("empty-next-" + i++);
            s.page = 3;
            String a = row(descending ? "9" : "1", FIRST, ""),
                    b = row(descending ? "7" : "3", FIRST, ""),
                    c = row(descending ? "2" : "9", FIRST, "");
            String boundary = descending ? "7" : "3",
                    empty = descending ? "5" : "5",
                    last = descending ? "2" : "9";
            program(
                    s.name,
                    List.of(
                            page("submissions", null, boundary, 3, a, b),
                            page("submissions", boundary, empty, 3),
                            page("submissions", empty, last, 3, c),
                            page("submissions", last, null, 3)));
            success(run(s));
            consumed(s.name, 4);
            assertRows(
                    s.name,
                    List.of(
                            expected("submissions", a),
                            expected("submissions", b),
                            expected("submissions", c)));
        }
    }

    @Test
    void filtersHalfOpenUpdateInstantsLocallyWithoutDatePushdownOrPrematurePageTermination()
            throws Exception {
        Settings s = new Settings("window");
        s.page = 5;
        String before = row("5", "2024-02-28T23:59:59.999999999Z", ""),
                lower = row("4", "2024-02-29T01:00:00+01:00", EXTRA),
                end = row("3", LAST, ""),
                nano = row("2", "2024-02-29T23:59:59.999999999Z", EXTRA),
                outside = row("1", "2024-03-02T00:00:00Z", "");
        program(
                s.name,
                List.of(
                        page("submissions", null, "3", 5, before, lower, end),
                        page("submissions", "3", "1", 5, nano, outside),
                        page("submissions", "1", null, 5)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(expected("submissions", lower), expected("submissions", nano)));
    }

    @Test
    void rejectsRepeatedOrReversingIdsAndCursorRegressionsBeforePublishingTheOffendingPage()
            throws Exception {
        List<ObjectNode> bad =
                List.of(
                        page(
                                "submissions",
                                null,
                                "2",
                                10,
                                row("1", FIRST, ""),
                                row("1", FIRST, ""),
                                row("2", FIRST, "")),
                        page(
                                "submissions",
                                null,
                                "2",
                                10,
                                row("1", FIRST, ""),
                                row("3", FIRST, ""),
                                row("2", FIRST, "")));
        for (int i = 0; i < bad.size(); i++)
            fails(new Settings("bad-order-" + i), List.of(bad.get(i)), "advance");
        Settings across = new Settings("bad-next-order");
        program(
                across.name,
                List.of(
                        page(
                                "submissions",
                                null,
                                "3",
                                10,
                                row("1", FIRST, ""),
                                row("3", FIRST, "")),
                        page("submissions", "3", "2", 10)));
        Container.ExecResult result = run(across);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains("advance"), output);
        consumed(across.name, 2);
    }

    @Test
    void validatesNativeCountAndLastRecordContinuationRatherThanGuessingAfterFromDates()
            throws Exception {
        String one = row("1", FIRST, "");
        List<String> invalid =
                List.of(
                        "{\"data\":[" + one + "],\"pagination\":{\"count\":2,\"next\":1}}",
                        "{\"data\":[" + one + "],\"pagination\":{\"count\":1,\"next\":2}}",
                        "{\"data\":[" + one + "],\"pagination\":{\"count\":\"1\",\"next\":1}}",
                        "{\"data\":[" + one + "],\"pagination\":{\"count\":1,\"next\":\"1\"}}",
                        "{\"data\":[],\"pagination\":{\"count\":0,\"next\":0}}",
                        "{\"data\":[],\"pagination\":{\"count\":0,\"next\":9223372036854775808}}");
        for (int i = 0; i < invalid.size(); i++)
            fails(
                    new Settings("bad-continuation-" + i),
                    List.of(get("submissions", null, 10, invalid.get(i))),
                    "DocuSeal");
    }

    @Test
    void rejectsInvalidNativeIdsAndMissingOrMalformedUpdatedAtAtomically() throws Exception {
        List<String> invalid = new ArrayList<>();
        for (String id : List.of("0", "-1", "1.5", "\"1\"", "9223372036854775808", "null"))
            invalid.add(row(id, FIRST, ""));
        invalid.add("{\"id\":2}");
        invalid.add("{\"id\":2,\"updated_at\":null}");
        invalid.add(row("2", "2024-02-30T00:00:00Z", ""));
        invalid.add(row("2", "2024-02-29", ""));
        invalid.add("{\"id\":2,\"updated_at\":123,\"created_at\":\"2024-02-29T00:00:00Z\"}");
        for (int i = 0; i < invalid.size(); i++)
            fails(
                    new Settings("bad-native-" + i),
                    List.of(
                            get(
                                    "submissions",
                                    null,
                                    10,
                                    "{\"data\":["
                                            + row("1", FIRST, "")
                                            + ","
                                            + invalid.get(i)
                                            + "],\"pagination\":{\"count\":2,\"next\":null}}")),
                    "DocuSeal");
    }

    @Test
    void rejectsBrokenEnvelopesDuplicateJsonKeysAndTrailingTokensWithoutHttpReplay()
            throws Exception {
        String[] invalid = {
            "[]",
            "null",
            "{}",
            "{\"data\":{},\"pagination\":{\"count\":0}}",
            "{\"data\":[],\"pagination\":null}",
            "{\"data\":[null],\"pagination\":{\"count\":1}}",
            "{\"data\":[],\"data\":[],\"pagination\":{\"count\":0}}",
            "{\"data\":[{\"id\":1,\"id\":2,\"updated_at\":\"2024-02-29T00:00:00Z\"}],\"pagination\":{\"count\":1}}",
            "{\"data\":[],\"pagination\":{\"count\":0}} []"
        };
        for (int i = 0; i < invalid.length; i++) {
            Settings s = new Settings("bad-envelope-" + i);
            s.retries = 3;
            fails(s, List.of(get("submissions", null, 10, invalid[i])), "DocuSeal");
        }
    }

    @Test
    void enforcesPerResourcePageBudgetsAndNativeRequestedPageSize() throws Exception {
        Settings budget = new Settings("page-budget");
        budget.pages = 1;
        program(budget.name, List.of(page("submissions", null, "1", 10, row("1", FIRST, ""))));
        Container.ExecResult result = run(budget);
        assertNotEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
        assertTrue((result.getStdout() + result.getStderr()).contains("max_pages_per_resource"));
        consumed(budget.name, 1);
        Settings oversized = new Settings("over-page");
        oversized.page = 1;
        fails(
                oversized,
                List.of(
                        page(
                                "submissions",
                                null,
                                null,
                                1,
                                row("1", FIRST, ""),
                                row("2", FIRST, ""))),
                "page");
    }

    @Test
    void enforcesExactByteCapsBeforeAndAfterGzipAndPreservesNativeRecords() throws Exception {
        String prefix = "{\"id\":1,\"updated_at\":\"2024-02-29T00:00:00Z\",\"text\":\"数据",
                suffix = "\"}";
        ObjectNode empty = page("submissions", null, null, 10, prefix + suffix);
        int padding =
                1024 - empty.path("response").asText().getBytes(StandardCharsets.UTF_8).length;
        String exact = prefix + "x".repeat(padding) + suffix;
        for (String mode : List.of("json", "gzip")) {
            Settings s = new Settings("cap-at-" + mode);
            s.bytes = 1024;
            ObjectNode response = page("submissions", null, null, 10, exact).put("mode", mode);
            assertEquals(
                    1024,
                    response.path("response").asText().getBytes(StandardCharsets.UTF_8).length);
            program(s.name, List.of(response));
            success(run(s));
            consumed(s.name, 1);
            assertRows(s.name, List.of(expected("submissions", exact)));
            Settings over = new Settings("cap-over-" + mode);
            over.bytes = 1024;
            over.retries = 3;
            fails(
                    over,
                    List.of(
                            page(
                                            "submissions",
                                            null,
                                            null,
                                            10,
                                            prefix + "x".repeat(padding + 1) + suffix)
                                    .put("mode", mode)),
                    "max_response_bytes");
        }
        for (boolean chunked : List.of(false, true)) {
            Settings stored = new Settings("wire-over-stored-" + chunked);
            stored.bytes = 1024;
            stored.retries = 3;
            fails(
                    stored,
                    List.of(
                            page("submissions", null, null, 10, exact)
                                    .put("mode", "stored_gzip")
                                    .put("chunked", chunked)),
                    "wire response exceeds max_response_bytes");
        }
    }

    @Test
    void rejectsCorruptCompressionWrongMimeAndInvalidUtf8WithoutReplayingSuccess()
            throws Exception {
        String row = row("1", FIRST, EXTRA);
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings s = new Settings(mode);
            s.retries = 3;
            fails(
                    s,
                    List.of(page("submissions", null, null, 10, row).put("mode", mode)),
                    "DocuSeal");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1")) {
            Settings s = new Settings("mime-" + mime.length());
            fails(
                    s,
                    List.of(page("submissions", null, null, 10, row).put("mime", mime)),
                    "DocuSeal");
        }
        fails(
                new Settings("encoding"),
                List.of(page("submissions", null, null, 10, row).put("encoding", "br")),
                "DocuSeal");
        fails(
                new Settings("utf8"),
                List.of(
                        get("submissions", null, 10, "")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(
                                                        new byte[] {
                                                            '{',
                                                            '"',
                                                            (byte) 0xc3,
                                                            '(',
                                                            '"',
                                                            ':',
                                                            '1',
                                                            '}'
                                                        }))),
                "DocuSeal");
    }

    @Test
    void rejectsExcessNestingNumberLengthAndTokenWorkBeforeAnyPublication() throws Exception {
        String nested = "[".repeat(95) + "0" + "]".repeat(95);
        String tokens = "[" + String.join(",", Collections.nCopies(750001, "null")) + "]";
        List<String> raw =
                List.of(
                        row("1", FIRST, ",\"extra\":" + nested),
                        row("1", FIRST, ",\"extra\":" + "9".repeat(501)),
                        row("1", FIRST, ",\"extra\":" + tokens));
        for (int i = 0; i < raw.size(); i++) {
            Settings s = new Settings("json-work-" + i);
            s.retries = 3;
            fails(s, List.of(page("submissions", null, null, 10, raw.get(i))), "DocuSeal");
        }
    }

    @Test
    void retriesOnlyEligibleFailuresWithinTheProviderAndOperationBudgets() throws Exception {
        String row = row("1", FIRST, EXTRA);
        for (int status : List.of(408, 429, 500, 502, 503, 504)) {
            Settings s = new Settings("retry-" + status);
            s.retries = 1;
            ObjectNode retry =
                    get("submissions", null, 10, "private-provider-message")
                            .put("status", status)
                            .put("Retry-After", status == 429 ? "1" : "0");
            program(s.name, List.of(retry, page("submissions", null, null, 10, row)));
            success(run(s));
            consumed(s.name, 2);
            assertRows(s.name, List.of(expected("submissions", row)));
            if (status == 429) delayAtLeast(s.name, 900);
        }
        Settings dates = new Settings("retry-date");
        dates.retries = 1;
        program(
                dates.name,
                List.of(
                        get("submissions", null, 10, "")
                                .put("status", 429)
                                .put("retry_after_date_seconds", 3),
                        page("submissions", null, null, 10, row)));
        success(run(dates));
        consumed(dates.name, 2);
        delayAtLeast(dates.name, 1500);
        Settings exhausted = new Settings("retry-exhausted");
        exhausted.retries = 1;
        fails(
                exhausted,
                List.of(
                        get("submissions", null, 10, "").put("status", 503).put("Retry-After", "0"),
                        get("submissions", null, 10, "")
                                .put("status", 503)
                                .put("Retry-After", "0")),
                "HTTP 503");
    }

    @Test
    void boundsUnknownAndConflictingRateLimitHintsAndRejectsUnaffordableDelays() throws Exception {
        String row = row("1", FIRST, EXTRA);
        for (String hint : List.of("missing", "not-a-date", "conflicting")) {
            Settings s = new Settings("hint-" + hint);
            s.retries = 1;
            ObjectNode retry = get("submissions", null, 10, "").put("status", 429);
            if (hint.equals("not-a-date")) retry.put("Retry-After", "soon");
            if (hint.equals("conflicting")) retry.putArray("Retry-After").add("0").add("1");
            program(s.name, List.of(retry, page("submissions", null, null, 10, row)));
            success(run(s));
            consumed(s.name, 2);
            assertRows(s.name, List.of(expected("submissions", row)));
            delayAtLeast(s.name, 900);
        }
        Settings cap = new Settings("hint-delay-cap");
        cap.retries = 1;
        cap.retryDelay = 500;
        fails(
                cap,
                List.of(
                        get("submissions", null, 10, "")
                                .put("status", 503)
                                .put("Retry-After", "2")),
                "max_retry_delay_ms");
        Settings deadline = new Settings("hint-deadline");
        deadline.retries = 1;
        deadline.connect = 1000;
        deadline.timeout = 1500;
        deadline.operation = 2000;
        fails(
                deadline,
                List.of(
                        get("submissions", null, 10, "")
                                .put("status", 429)
                                .put("Retry-After", "60")),
                "operation deadline");
    }

    @Test
    void rejectsPermanentPermissionsRedirectsAndUnsafeCustomOriginsBeforeLeakingToken()
            throws Exception {
        for (int code : List.of(400, 401, 403, 404)) {
            Settings s = new Settings("permanent-" + code);
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            get("submissions", null, 10, "private-provider-message")
                                    .put("status", code)),
                    "HTTP " + code);
        }
        Settings redirect = new Settings("redirect");
        redirect.retries = 3;
        fails(
                redirect,
                List.of(
                        get("submissions", null, 10, "")
                                .put("status", 302)
                                .put("mode", "redirect")),
                "HTTP 302");
        String[] urls = {
            "http://docuseal-fixture.invalid/api",
            "https://user:secret@docuseal-fixture.invalid/api",
            "https://docuseal-fixture.invalid/api/private",
            "https://docuseal-fixture.invalid/api?token=secret",
            "https://docuseal-fixture.invalid/api#fragment"
        };
        for (int i = 0; i < urls.length; i++) {
            Settings s = new Settings("unsafe-url-" + i);
            s.url = urls[i];
            fails(s, List.of(), "api_url");
        }
    }

    @Test
    void rejectsInvalidOptionsBeforeHttpsAndTreatsEqualDateBoundsAsEmpty() throws Exception {
        List<String> keys =
                List.of(
                        "page_size",
                        "max_pages_per_resource",
                        "max_response_bytes",
                        "connect_timeout_ms",
                        "request_timeout_ms",
                        "operation_timeout_ms",
                        "max_retries",
                        "max_retry_delay_ms");
        for (String key : keys) {
            Settings s = new Settings("bad-option-" + key);
            s.override = key;
            s.overrideValue = key.equals("max_retries") ? -1 : 0;
            fails(s, List.of(), key);
        }
        Settings missing = new Settings("missing-start");
        missing.start = null;
        fails(missing, List.of(), "start_date");
        Settings start = new Settings("bad-start");
        start.start = "2024-02-30T00:00:00Z";
        fails(start, List.of(), "start_date");
        Settings end = new Settings("bad-end");
        end.end = "2024-02-28T00:00:00Z";
        fails(end, List.of(), "end_date");
        Settings duplicate = new Settings("duplicate-resource");
        duplicate.resources = "submissions,submissions";
        fails(duplicate, List.of(), "resources");
        Settings none = new Settings("unknown-resource");
        none.resources = "unknown";
        fails(none, List.of(), "resources");
        Settings equal = new Settings("empty-window");
        equal.end = FIRST;
        program(equal.name, List.of());
        success(run(equal));
        consumed(equal.name, 0);
        assertRows(equal.name, List.of());
    }

    @Test
    void preservesHostnameVerificationAndIsolatesCustomTrustToThisSource() throws Exception {
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings hostname = new Settings("wrong-name");
        hostname.trust = wrongNameTrust;
        fails(hostname, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
    }

    @Test
    void boundsTrickledResponsesAndCancelsInFlightSocketsWithoutPublishing() throws Exception {
        Settings slow = new Settings("trickle-deadline");
        slow.timeout = 1500;
        slow.connect = 1000;
        slow.operation = 2500;
        slow.retries = 0;
        fails(slow, List.of(get("submissions", null, 10, "{").put("mode", "trickle")), "DocuSeal");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(slow.name + ".disconnect"));
        assertTrue(
                Long.parseLong(engine.lines(slow.name + ".disconnect").get(0))
                                - Long.parseLong(engine.lines(slow.name + ".started").get(0))
                        < 10000);
        Settings s = new Settings("cancel");
        program(
                s.name,
                List.of(
                        page("submissions", null, null, 10, row("1", FIRST, EXTRA))
                                .put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeSettings(s, id, false));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".disconnect"));
            running.get(30, TimeUnit.SECONDS);
            consumed(s.name, 1);
            assertRows(s.name, List.of());
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void restoresACommittedNativePageCursorWithoutRefetchingItsPrefix() throws Exception {
        Settings s = new Settings("page-savepoint");
        String a = row("9007199254740995", FIRST, EXTRA), b = row("9007199254740993", FIRST, EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                page("submissions", null, "9007199254740995", 10, a),
                                page("submissions", "9007199254740995", "9007199254740993", 10, b)
                                        .put("mode", "partial")));
        assertRows(s.name, List.of(expected("submissions", a)));
        program(
                "page-restored",
                List.of(
                        page("submissions", "9007199254740995", "9007199254740993", 10, b),
                        page("submissions", "9007199254740993", null, 10)));
        success(engine.executeSettings(s, id, true));
        consumed("page-restored", 2);
        assertRows(s.name, List.of(expected("submissions", a), expected("submissions", b)));
    }

    @Test
    void restoresAResourceTransitionWithoutRequeryingCompletedResources() throws Exception {
        Settings s = new Settings("resource-savepoint");
        s.resources = "submissions,templates";
        String a = row("1", FIRST, EXTRA), b = row("2", FIRST, EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                page("submissions", null, null, 10, a),
                                page("templates", null, null, 10, b).put("mode", "partial")));
        assertRows(s.name, List.of(expected("submissions", a)));
        program("resource-restored", List.of(page("templates", null, null, 10, b)));
        success(engine.executeSettings(s, id, true));
        consumed("resource-restored", 1);
        assertRows(s.name, List.of(expected("submissions", a), expected("templates", b)));
    }

    @Test
    void restoresATerminalSavepointWithoutAnyAuthenticatedRequestOrDuplicateRows()
            throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/docuseal-terminal.conf";
        String row = row("1", FIRST, EXTRA);
        program(s.name, List.of(page("submissions", null, null, 10, row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeSettings(s, id, false));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(s.name, List.of(expected("submissions", row))));
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, 1);
        program("terminal-restored", List.of());
        Future<Container.ExecResult> resumed =
                tasks.submit(() -> engine.executeSettings(s, id, true));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-restored", 0);
            assertRows(s.name, List.of(expected("submissions", row)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void verifiesSerialized32Of33FingerprintFrozenUpperScopeAndZeroWorkWithPackagedReaders()
            throws Exception {
        for (String mode :
                List.of(
                        "ascending",
                        "descending",
                        "changed-prefix",
                        "changed-suffix",
                        "reordered-object",
                        "filtered-change",
                        "frozen")) {
            boolean descending = mode.equals("descending"),
                    filtered = mode.equals("filtered-change") || mode.equals("frozen");
            List<String> first = new ArrayList<>();
            for (int i = 0; i < 33; i++)
                first.add(
                        row(
                                Integer.toString(descending ? 33 - i : i + 1),
                                FIRST,
                                ",\"marker\":\"synthetic-response-record\""));
            if (filtered) first.add(row("34", "2100-01-01T00:00:00Z", ",\"marker\":\"outside\""));
            List<String> second = new ArrayList<>(first);
            if (mode.equals("changed-prefix"))
                second.set(0, second.get(0).replace("synthetic-response-record", "changed"));
            if (mode.equals("changed-suffix"))
                second.set(32, second.get(32).replace("synthetic-response-record", "changed"));
            if (mode.equals("filtered-change"))
                second.set(33, second.get(33).replace("outside", "changed"));
            if (mode.equals("reordered-object"))
                for (int i = 0; i < 33; i++)
                    second.set(
                            i,
                            "{\"marker\":\"synthetic-response-record\",\"updated_at\":\"2024-02-29T00:00:00Z\",\"id\":"
                                    + (i + 1)
                                    + "}");
            String after = descending ? "1" : filtered ? "34" : "33";
            List<ObjectNode> steps = new ArrayList<>();
            steps.add(page("submissions", null, after, 50, first.toArray(new String[0])));
            steps.add(page("submissions", null, after, 50, second.toArray(new String[0])));
            boolean rejected = mode.startsWith("changed-") || mode.equals("filtered-change");
            if (!rejected) steps.add(page("submissions", after, null, 50));
            program("probe-" + mode, steps);
            success(engine.probe(mode));
            consumed("probe-" + mode, rejected ? 2 : 3);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String row(String id, String updated, String extra) {
        return "{\"id\":"
                + id
                + ",\"updated_at\":"
                + JSON.getNodeFactory().textNode(updated)
                + extra
                + "}";
    }

    private static JsonNode expected(String resource, String raw) throws IOException {
        JsonNode value = JSON.readTree(raw);
        ObjectNode result =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put(
                                "updated_at",
                                OffsetDateTime.parse(value.path("updated_at").textValue())
                                        .toInstant()
                                        .toString());
        result.set("id", value.path("id"));
        result.set("record", value);
        return result;
    }

    private static ObjectNode get(String resource, String after, int limit, String response) {
        ObjectNode step =
                JSON.createObjectNode().put("path", "/api/" + resource).put("response", response);
        ObjectNode query = step.putObject("query").put("limit", Integer.toString(limit));
        if (after != null) query.put("after", after);
        return step;
    }

    private static ObjectNode page(
            String resource, String after, String next, int limit, String... rows) {
        return get(
                resource,
                after,
                limit,
                "{\"data\":["
                        + String.join(",", rows)
                        + "],\"pagination\":{\"count\":"
                        + rows.length
                        + ",\"next\":"
                        + (next == null ? "null" : next)
                        + "}}");
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeSettings(s, id, false));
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
            assertTrue(parsed.isObject() && parsed.size() == 4, line);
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
        return engine.executeSettings(settings, jobId(), false);
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(DocuSealPeer.SECRET), "client secret leaked");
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
                                DocuSealPeer.PASSWORD,
                                "-keypass",
                                DocuSealPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DocuSealPeer.PASSWORD.toCharArray());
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
     * Passes a complete native source object through argv without shell interpolation.
     *
     * <p>Per-source parallelism remains one and PEM trust is isolated to this test origin.
     */
    private static final class Settings {
        final String name;
        String trust = DocuSealIT.trust,
                config = "/docuseal.conf",
                resources = "submissions",
                start = FIRST,
                end = LAST,
                url = "https://" + DocuSealPeer.HOST + "/api",
                override;
        Object overrideValue;
        int page = 10,
                pages = 10000,
                bytes = 16777216,
                connect = 10000,
                timeout = 30000,
                operation = 120000,
                retries = 0,
                retryDelay = 60000;

        Settings(String name) {
            this.name = name;
        }

        ObjectNode source() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("parallelism", 1)
                            .put("plugin_output", "docuseal_rows")
                            .put("token", DocuSealPeer.SECRET)
                            .put("api_url", url)
                            .put("tls_trust_certificate", trust)
                            .put("page_size", page)
                            .put("max_pages_per_resource", pages)
                            .put("max_response_bytes", bytes)
                            .put("connect_timeout_ms", connect)
                            .put("request_timeout_ms", timeout)
                            .put("operation_timeout_ms", operation)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", retryDelay);
            if (start != null) source.put("start_date", start);
            if (end != null) source.put("end_date", end);
            if (resources != null) {
                ArrayNode selected = source.putArray("resources");
                for (String resource : resources.split(",")) selected.add(resource);
            }
            if (override != null) {
                if (overrideValue instanceof Integer) source.put(override, (Integer) overrideValue);
                else source.put(override, (String) overrideValue);
            }
            return source;
        }
    }
    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/docuseal-peer";
        private final Path fixtures;
        private final HttpClient checkpoints =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        private Engine(Path fixtures) {
            this.fixtures = fixtures;
        }

        private Container.ExecResult executeSettings(
                Settings settings, String jobId, boolean restore)
                throws IOException, InterruptedException {
            // Materialize the typed job before plugin discovery, then keep the standard
            // E2E entry point (including its thread cleanup checks).
            Path template = ContainerUtil.getResourcesFile(settings.config).toPath();
            String document = Files.readString(template);
            String sourceMarker = "DocuSeal { parallelism = 1 }";
            if (!document.contains(sourceMarker)) {
                throw new IOException("Missing DocuSeal source in the fixture template");
            }
            document = document.replace(sourceMarker, "DocuSeal " + settings.source());
            Path config = Files.createTempFile(template.getParent(), "docuseal-job-", ".conf");
            try {
                Files.writeString(config, document);
                String file = "/" + config.getFileName();
                String output = "api.output=" + settings.name;
                return restore ? restoreJob(file, jobId, output) : executeJob(file, jobId, output);
            } finally {
                Files.deleteIfExists(config);
            }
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
            container.withExtraHost(DocuSealPeer.HOST, "127.0.0.1");
            container.withExtraHost("docuseal-trap.invalid", "127.0.0.1");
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
                stage(container, DocuSealPeer.class);
                stage(container, DocuSealRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java DocuSeal fixture", failure);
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
                    DocuSealPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyAllConnectorJarToContainer(
                    server,
                    getConnectorModulePath(),
                    getConnectorNamePrefix(),
                    getConnectorType(),
                    SEATUNNEL_HOME);
            return server.execInContainer(
                    "java",
                    "-cp",
                    PEER
                            + "/classes:"
                            + PEER
                            + "/libs/*:/tmp/seatunnel/lib/*:/tmp/seatunnel/connectors/*",
                    DocuSealRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/docuseal-" + name;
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
