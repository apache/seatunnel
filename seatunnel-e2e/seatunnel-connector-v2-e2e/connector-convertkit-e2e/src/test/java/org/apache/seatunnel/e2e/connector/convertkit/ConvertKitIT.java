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
package org.apache.seatunnel.e2e.connector.convertkit;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.convertkit.ConvertKitRecoveryProbe;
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
import java.net.URLEncoder;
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
 * Executes ConvertKit source jobs using a packaged Zeta engine and a separate HTTPS peer.
 *
 * <p>An independent Kit V4 peer verifies native requests and exact committed rows.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class ConvertKitIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static final String START = "2024-02-29";
    private static final String END = "2024-03-02";
    private static final String ACCOUNT =
            "{\"user\":{\"id\":21,\"email\":\"synthetic@example.invalid\"},"
                    + "\"account\":{\"id\":123,\"name\":\"创作者🌍\",\"plan_type\":\"creator\","
                    + "\"timezone\":{\"utc_offset\":\"-05:00\"},\"plan\":{\"cancels_at\":null}}}";
    private static final String OTHER_ACCOUNT = "{\"user\":{\"id\":21},\"account\":{\"id\":456}}";
    private static String trust, wrongTrust, wrongNameTrust;
    @TempDir static Path directory;
    private final ExecutorService tasks = Executors.newCachedThreadPool();
    private Engine engine;
    private Future<Container.ExecResult> peer;
    private String active;

    @BeforeAll
    void startsOnlyOwnedTlsAndEngineServices() throws Exception {
        trust = identity("trusted", ConvertKitPeer.HOST);
        wrongTrust = identity("untrusted", ConvertKitPeer.HOST);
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

    @Test
    void readsAllThirteenNativeResourcesWithOAuthAndPreservesEveryAssociation() throws Exception {
        Settings s = new Settings("all-thirteen");
        s.auth = "oauth";
        s.token = ConvertKitPeer.OLD_ACCESS;
        String form = record(101, ",\"name\":\"归档表单🌟\",\"type\":\"hosted\",\"archived\":true");
        String sequence =
                record(
                        201,
                        ",\"name\":\"Welcome\",\"active\":false,\"schedule\":{\"send_days\":[\"monday\"]}");
        String tag = record(301, ",\"name\":\"Paid\",\"created_at\":\"2024-02-29T08:00:00Z\"");
        String subscriber =
                record(
                        12,
                        ",\"email_address\":\"subscriber@example.invalid\",\"state\":\"cancelled\",\"fields\":{\"emoji\":\"Ö🌍\",\"missing\":null},\"created_at\":\"2024-02-28T12:11:10-05:00\"");
        String broadcast =
                record(
                        13,
                        ",\"subject\":\"Newsletter\",\"content\":\"<p>édition 🌟</p>\",\"email_template\":null,\"subscriber_filter\":[{\"all\":true}]");
        String formMember =
                record(12, ",\"added_at\":\"2024-02-29T09:00:00-05:00\",\"state\":\"inactive\"");
        String sequenceMember =
                record(12, ",\"added_at\":\"2024-03-01T12:03:04Z\",\"fields\":{\"level\":null}");
        String tagMember =
                record(12, ",\"state\":\"bounced\",\"tagged_at\":\"2024-03-01T12:03:05Z\"");
        String field = record(401, ",\"key\":\"tracking_id\",\"label\":\"Original label\"");
        String purchase =
                record(
                        901,
                        ",\"transaction_id\":\"ref-001\",\"currency\":\"USD\",\"total\":123456789012345678.1234500,\"products\":[{\"unit_price\":0.012300,\"sku\":null,\"quantity\":2}]");
        String segment = record(501, ",\"name\":\"New members\"");
        String template =
                record(601, ",\"name\":\"Plain mail\",\"is_default\":true,\"category\":\"HTML\"");
        List<ObjectNode> script =
                List.of(
                        forms(s, null, null, form),
                        list(s, "sequences", "sequences", "", null, null, sequence),
                        tags(s, null, null, tag),
                        list(
                                s,
                                "subscribers",
                                "subscribers",
                                "&status=all&sort_field=updated_at&sort_order=asc&updated_after=2024-02-29&updated_before=2024-03-02",
                                null,
                                null,
                                subscriber),
                        list(s, "broadcasts", "broadcasts", "", null, null, broadcast),
                        forms(s, null, null, form),
                        list(
                                s,
                                "forms/101/subscribers",
                                "subscribers",
                                "&status=all&added_after=2024-02-29&added_before=2024-03-02",
                                null,
                                null,
                                formMember),
                        list(s, "sequences", "sequences", "", null, null, sequence),
                        list(
                                s,
                                "sequences/201/subscribers",
                                "subscribers",
                                "&status=all&added_after=2024-02-29&added_before=2024-03-02",
                                null,
                                null,
                                sequenceMember),
                        tags(s, null, null, tag),
                        list(
                                s,
                                "tags/301/subscribers",
                                "subscribers",
                                "&status=all&tagged_after=2024-02-29&tagged_before=2024-03-02",
                                null,
                                null,
                                tagMember),
                        get("account", "", ACCOUNT),
                        list(s, "custom_fields", "custom_fields", "", null, null, field),
                        list(s, "purchases", "purchases", "", null, null, purchase),
                        list(s, "segments", "segments", "", null, null, segment),
                        list(s, "email_templates", "email_templates", "", null, null, template));
        script.forEach(step -> step.put("auth", "old"));
        ok(
                s,
                script,
                wanted("forms", null, form),
                wanted("sequences", null, sequence),
                wanted("tags", null, tag),
                wanted("subscribers", null, subscriber),
                wanted("broadcasts", null, broadcast),
                wanted("form_subscribers", "101", formMember),
                wanted("sequence_subscribers", "201", sequenceMember),
                wanted("tag_subscribers", "301", tagMember),
                wanted("current_account", null, ACCOUNT),
                wanted("custom_fields", null, field),
                wanted("purchases", null, purchase),
                wanted("segments", null, segment),
                wanted("email_templates", null, template));
    }

    @Test
    void readsAccountAsOneUnmodifiedObjectWithTheApiKeyHeader() throws Exception {
        Settings s = new Settings("key-account", "current_account");
        ok(s, List.of(get("account", "", ACCOUNT)), wanted("current_account", null, ACCOUNT));
    }

    @Test
    void usesTheNativeCursorForSegmentsAndTemplatesEvenWhenOldLinksArePresent() throws Exception {
        Settings s = new Settings("new-cursor", "segments", "email_templates");
        String a = record(1, ",\"name\":\"first\""), b = record(2, ",\"name\":\"second\"");
        ObjectNode segment = page(s.size, "segments", "r&x=+/? % 🌍", a);
        segment.putObject("links").put("next", "https://convertkit-trap.invalid/leak");
        ObjectNode template = page(s.size, "email_templates", "templates=+/", b);
        template.putObject("links").put("next", "https://convertkit-trap.invalid/outside");
        ok(
                s,
                List.of(
                        get("segments", "per_page=2", segment.toString()),
                        list(s, "segments", "segments", "", "r&x=+/? % 🌍", null),
                        get("email_templates", "per_page=2", template.toString()),
                        list(s, "email_templates", "email_templates", "", "templates=+/", null)),
                wanted("segments", null, a),
                wanted("email_templates", null, b));
    }

    @Test
    void followsOneThousandRowsAndOneMoreWithoutDroppingExactLargeIds() throws Exception {
        Settings s = new Settings("native-limit", "tags");
        s.size = 1000;
        String[] page = new String[1000];
        JsonNode[] expected = new JsonNode[1001];
        for (int i = 0; i < page.length; i++) {
            page[i] = record(i + 1, "");
            expected[i] = wanted("tags", null, page[i]);
        }
        String tail = "{\"id\":922337203685477580812345,\"name\":\"large native ID\"}";
        expected[1000] = wanted("tags", null, tail);
        ok(s, List.of(tags(s, null, "one-more", page), tags(s, "one-more", null, tail)), expected);
    }

    @Test
    void readsHiddenParentsAcrossPagesAndResetsEqualChildCursorValuesForEachParent()
            throws Exception {
        Settings s = new Settings("children-only", "tag_subscribers");
        String parent1 = record(301, ",\"name\":\"first\"");
        String parent2 = record(302, ",\"name\":\"second\"");
        String same = record(12, ",\"state\":\"active\"");
        String other = record(22, ",\"state\":\"cancelled\"");
        ok(
                s,
                List.of(
                        tags(s, null, "parents-2", parent1),
                        tagMembers(s, 301, null, "same-child-cursor", same),
                        tagMembers(s, 301, "same-child-cursor", null, other),
                        tags(s, "parents-2", null, parent2),
                        tagMembers(s, 302, null, "same-child-cursor"),
                        tagMembers(s, 302, "same-child-cursor", null, same)),
                wanted("tag_subscribers", "301", same),
                wanted("tag_subscribers", "301", other),
                wanted("tag_subscribers", "302", same));
    }

    @Test
    void advancesThroughShortAndEmptyPagesAndStopsOnFalseWithAnEndCursor() throws Exception {
        Settings s = new Settings("short-empty", "forms");
        String a = record(1, ""), b = record(3, "");
        ObjectNode terminal = page(s.size, "forms", null, b);
        ((ObjectNode) terminal.path("pagination")).put("end_cursor", "terminal-unused");
        ok(
                s,
                List.of(
                        forms(s, null, "short", a),
                        forms(s, "short", "empty"),
                        get("forms", "per_page=2&status=all&after=empty", terminal.toString())),
                wanted("forms", null, a),
                wanted("forms", null, b));
    }

    @Test
    void rejectsMissingOrCyclicContinuationWithoutUsingOtherLinks() throws Exception {
        Settings missing = new Settings("missing-cursor", "tags");
        ObjectNode noCursor = page(missing.size, "tags", "unused");
        ((ObjectNode) noCursor.path("pagination")).putNull("end_cursor");
        noCursor.putObject("links").put("next", "https://convertkit-trap.invalid/next");
        fails(missing, List.of(get("tags", "per_page=2", noCursor.toString())), "end_cursor");
        Settings same = new Settings("same-cursor", "tags");
        fails(same, List.of(tags(same, null, "a"), tags(same, "a", "a")), "end_cursor");
        Settings cyclic = new Settings("cyclic-cursor", "tags");
        fails(
                cyclic,
                List.of(tags(cyclic, null, "a"), tags(cyclic, "a", "b"), tags(cyclic, "b", "a")),
                "end_cursor");
    }

    @Test
    void rejectsInvalidPaginationNativeIdsAndHttp200ProviderErrors() throws Exception {
        Settings metadata = new Settings("metadata", "tags");
        ObjectNode invalid = page(metadata.size, "tags", null);
        ((ObjectNode) invalid.path("pagination")).put("has_next_page", "false");
        fails(metadata, List.of(get("tags", "per_page=2", invalid.toString())), "page metadata");
        Settings tooMany = new Settings("too-many", "tags");
        fails(
                tooMany,
                List.of(tags(tooMany, null, null, record(1, ""), record(2, ""), record(3, ""))),
                "page metadata");
        Settings badId = new Settings("wrong-id", "tags");
        fails(badId, List.of(tags(badId, null, null, "{\"id\":1.25}")), "native ID");
        Settings repeat = new Settings("repeat-id", "tags");
        fails(repeat, List.of(tags(repeat, null, null, record(1, ""), record(1, ""))), "native ID");
        Settings errors = new Settings("json-errors", "tags");
        ObjectNode partial = page(errors.size, "tags", null, record(1, ""));
        partial.putArray("errors").add("private-provider-message");
        fails(errors, List.of(get("tags", "per_page=2", partial.toString())), "provider errors");
        assertRows(errors.name, List.of());
    }

    @Test
    void limitsEachCursorChainAndTheCombinedHiddenParentBudget() throws Exception {
        Settings chain = new Settings("chain-cap", "tags");
        chain.maxPages = 1;
        fails(chain, List.of(tags(chain, null, "advance")), "max_pages_per_collection");
        Settings scan = new Settings("scan-cap", "tag_subscribers");
        scan.scanPages = 1;
        fails(scan, List.of(tags(scan, null, null, record(67, ""))), "max_pages_per_scan");
        Settings exact = new Settings("exact-cap", "tag_subscribers");
        exact.scanPages = 2;
        exact.maxPages = 1;
        String row = record(1, "");
        ok(
                exact,
                List.of(
                        tags(exact, null, null, record(67, "")),
                        tagMembers(exact, 67, null, null, row)),
                wanted("tag_subscribers", "67", row));
    }

    @Test
    void rejectsApiKeyPurchasesAndInvalidDateScopesBeforeMakingRequests() throws Exception {
        fails(
                new Settings("key-purchases", "purchases"),
                List.of(),
                "purchases requires auth_type=oauth");
        fails(new Settings("key-all"), List.of(), "purchases requires auth_type=oauth");
        Settings range = new Settings("reverse-range", "subscribers");
        range.start = "2024-03-03";
        fails(range, List.of(), "end_date");
        Settings time = new Settings("bad-day", "subscribers");
        time.start = "2024-02-29T12:00:00Z";
        fails(time, List.of(), "start_date");
        Settings invalid = new Settings("misspelled-resource", "subscriber");
        fails(invalid, List.of(), "resources");
        Settings size = new Settings("page-too-big", "tags");
        size.size = 1001;
        fails(size, List.of(), "page_size");
        Settings noAccount = rotating("wrong-account-format", "tags");
        noAccount.account = "";
        fails(noAccount, List.of(), "account_id");
        Settings relative = rotating("relative-secret", "tags");
        relative.secretFile = "relative-file";
        fails(relative, List.of(), "token_file");
    }

    @Test
    void checksTheOAuthAccountThenChangesCredentialsAfterAnActualUnauthorizedRead()
            throws Exception {
        Settings s = rotating("oauth-401-rotate", "purchases");
        setAccess(ConvertKitPeer.OLD_ACCESS);
        String transaction = record(13, ",\"currency\":\"USD\",\"total\":4.0000");
        ok(
                s,
                List.of(
                        auth(get("account", "", ACCOUNT), "old"),
                        auth(list(s, "purchases", "purchases", "", null, null), "old")
                                .put("status", 401)
                                .put("rotate", "new"),
                        auth(get("account", "", ACCOUNT), "new"),
                        auth(
                                list(s, "purchases", "purchases", "", null, null, transaction),
                                "new")),
                wanted("purchases", null, transaction));
    }

    @Test
    void revalidatesAPerPageTokenChangeAndBlocksAForeignAccountBeforeReadingIt() throws Exception {
        Settings s = rotating("rotated-foreign-scope", "tags");
        setAccess(ConvertKitPeer.OLD_ACCESS);
        fails(
                s,
                List.of(
                        auth(get("account", "", ACCOUNT), "old"),
                        auth(tags(s, null, "next", record(1, "")), "old").put("rotate", "foreign"),
                        auth(get("account", "", OTHER_ACCOUNT), "foreign")),
                "credential Kit account does not match account_id");
    }

    @Test
    void rejectsMissingOrMalformedExternalCredentialsAndDoesNotRetryTheSame401() throws Exception {
        Settings missing = rotating("missing-token-file", "tags");
        missing.secretFile = "/tmp/convertkit-peer/fixture-missing.token";
        fails(missing, List.of(), "token_file");
        Settings invalid = rotating("malformed-token-file", "tags");
        setAccess("line-one\nline-two");
        fails(invalid, List.of(), "token_file");
        Settings original = rotating("unchanged-auth", "tags");
        setAccess(ConvertKitPeer.OLD_ACCESS);
        fails(
                original,
                List.of(
                        auth(get("account", "", ACCOUNT), "old"),
                        auth(tags(original, null, null), "old").put("status", 401)),
                "no replacement access token");
    }

    @Test
    void retriesReadOnlyQueriesOn503ButLeavesPermanentErrorsVisible() throws Exception {
        for (int status : List.of(400, 401, 403, 404)) {
            Settings denied = new Settings("http-" + status, "tags");
            fails(
                    denied,
                    List.of(
                            tags(denied, null, null)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        Settings retry = new Settings("retry-read", "tags");
        retry.retries = 1;
        ok(retry, List.of(tags(retry, null, null).put("status", 503), tags(retry, null, null)));
        Settings exhausted = new Settings("retry-exhausted", "tags");
        exhausted.retries = 1;
        ObjectNode fail = tags(exhausted, null, null).put("status", 503);
        fails(exhausted, List.of(fail, fail), "2 attempts");
    }

    @Test
    void usesTheNativeMinuteForPlainText429WithoutRetryAfter() throws Exception {
        Settings s = new Settings("native-throttle", "tags");
        s.operation = 95000;
        s.retries = 1;
        ObjectNode first =
                tags(s, null, null)
                        .put("status", 429)
                        .put("mime", "text/plain")
                        .put("response", "Retry later");
        ok(s, List.of(first, tags(s, null, null)));
        delayAtLeast(s.name, 60000);

        Settings limited = new Settings("native-throttle-budget", "tags");
        limited.retries = 1;
        limited.retryDelay = 500;
        fails(limited, List.of(first), "max_retry_delay_ms");
        Settings shortDeadline = new Settings("native-throttle-deadline", "tags");
        shortDeadline.retries = 1;
        shortDeadline.request = 1500;
        shortDeadline.operation = 2000;
        fails(shortDeadline, List.of(first), "delay exceeds the operation deadline");
    }

    @Test
    void pacesRequestsAndHonorsAnExplicitAdditionalRetryDelay() throws Exception {
        Settings pacing = new Settings("paced-pages", "tags");
        pacing.interval = 650;
        ok(pacing, List.of(tags(pacing, null, "pace"), tags(pacing, "pace", null)));
        delayAtLeast(pacing.name, 550);
        Settings retry = new Settings("retry-header", "tags");
        retry.retries = 1;
        ok(
                retry,
                List.of(
                        tags(retry, null, null).put("status", 429).put("Retry-After", "1"),
                        tags(retry, null, null)));
        delayAtLeast(retry.name, 1000);
    }

    @Test
    void verifiesTlsNameAndTrustSeparatelyAndNeverFollowsARedirect() throws Exception {
        Settings ca = new Settings("wrong-ca", "tags");
        ca.trust = wrongTrust;
        fails(ca, List.of(), "certificate");
        selectIdentity("wrong-name");
        try {
            Settings san = new Settings("wrong-san", "tags");
            san.trust = wrongNameTrust;
            fails(san, List.of(), "certificate");
        } finally {
            selectIdentity("trusted");
        }
        Settings redirect = new Settings("redirect", "tags");
        fails(
                redirect,
                List.of(tags(redirect, null, null).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void preservesGzipPayloadAndStopsAtBothWireAndDecodedSizeLimits() throws Exception {
        Settings s = new Settings("gzip", "tags");
        String row = record(1, ",\"name\":\"资料 🌍\",\"labels\":[true,null,\"α\"]");
        ok(s, List.of(tags(s, null, null, row).put("mode", "gzip")), wanted("tags", null, row));
        for (String mode : List.of("json", "gzip")) {
            Settings tiny = new Settings("body-" + mode, "tags");
            tiny.bytes = 256;
            String oversized = record(1, ",\"name\":\"" + "x".repeat(6000) + "\"");
            fails(
                    tiny,
                    List.of(tags(tiny, null, null, oversized).put("mode", mode)),
                    "max_response_bytes");
        }
    }

    @Test
    void rejectsMalformedUtf8DuplicateKeysAndTrailingJsonBeforePublishingRows() throws Exception {
        byte[] malformed = new byte[] {'{', '"', (byte) 0xff, '"', ':', '0', '}'};
        Settings utf8 = new Settings("bad-utf8", "tags");
        fails(
                utf8,
                List.of(
                        tags(utf8, null, null)
                                .put("bytes", Base64.getEncoder().encodeToString(malformed))),
                "UTF-8");
        Settings duplicate = new Settings("duplicate-json-key", "tags");
        fails(duplicate, List.of(get("tags", "per_page=2", "{\"tags\":null,\"tags\":[]}")), "JSON");
        Settings trailing = new Settings("trailing-json", "tags");
        fails(trailing, List.of(get("tags", "per_page=2", "{} {}")), "JSON");
    }

    @Test
    void stopsAContinuouslyTricklingPageAtTheRequestDeadline() throws Exception {
        Settings s = new Settings("deadline", "tags");
        s.request = 2000;
        s.operation = 3000;
        fails(s, List.of(tags(s, null, null).put("mode", "trickle")), "ConvertKit");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(s.name + ".disconnect"));
        long start = Long.parseLong(engine.lines(s.name + ".started").get(0));
        long end = Long.parseLong(engine.lines(s.name + ".disconnect").get(0));
        assertTrue(end - start < 6000L);
        assertRows(s.name, List.of());
    }

    @Test
    void cancelsARealJobWithAnIncompletePageWithoutPublishingRows() throws Exception {
        Settings s = new Settings("cancel", "tags");
        program(s.name, List.of(tags(s, null, null).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file, id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".disconnect"));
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
    void resumesTheSavedCursorWithAReplacementTokenForTheSameAccount() throws Exception {
        Settings s = rotating("new-token-savepoint", "tags");
        setAccess(ConvertKitPeer.OLD_ACCESS);
        String a = record(11, ",\"name\":\"before\""), b = record(22, ",\"name\":\"after\"");
        ObjectNode pending = tags(s, "next", null, b);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                auth(get("account", "", ACCOUNT), "old"),
                                auth(tags(s, null, "next", a), "old"),
                                auth(pending.deepCopy(), "old").put("mode", "partial")));
        setAccess(ConvertKitPeer.NEW_ACCESS);
        program(
                "new-token-restored",
                List.of(auth(get("account", "", ACCOUNT), "new"), auth(pending, "new")));
        success(engine.restoreJob(s.file, id, s.variables()));
        consumed("new-token-restored", 2);
        assertRows(s.name, List.of(wanted("tags", null, a), wanted("tags", null, b)));
    }

    @Test
    void restoresAParentAndItsChildCursorWithoutRescanningPriorAssociations() throws Exception {
        Settings s = new Settings("parent-child-savepoint", "tag_subscribers");
        String a = record(10, ",\"state\":\"inactive\"");
        String b = record(20, ",\"state\":\"active\"");
        String c = record(30, ",\"state\":\"bounced\"");
        ObjectNode parents = tags(s, null, null, record(301, ""), record(302, ""));
        ObjectNode pending = tagMembers(s, 302, "child-next", null, c);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                parents,
                                tagMembers(s, 301, null, null, a),
                                tagMembers(s, 302, null, "child-next", b),
                                pending.deepCopy().put("mode", "partial")));
        program("parent-child-restored", List.of(parents, pending));
        success(engine.restoreJob(s.file, id, s.variables()));
        consumed("parent-child-restored", 2);
        assertRows(
                s.name,
                List.of(
                        wanted("tag_subscribers", "301", a),
                        wanted("tag_subscribers", "302", b),
                        wanted("tag_subscribers", "302", c)));
    }

    @Test
    void stopsRestoringAChildWhenItsSavedParentPageChanged() throws Exception {
        Settings s = new Settings("changed-parent-savepoint", "tag_subscribers");
        ObjectNode original = tags(s, null, null, record(301, ",\"name\":\"original\""));
        ObjectNode pending = tagMembers(s, 301, null, null, record(13, "")).put("mode", "partial");
        String id = saveBlocked(s, List.of(original, pending));
        program(
                "changed-parent-restored",
                List.of(tags(s, null, null, record(301, ",\"name\":\"changed\""))));
        Container.ExecResult result = engine.restoreJob(s.file, id, s.variables());
        assertNotEquals(0, result.getExitCode());
        assertTrue(
                (result.getStdout() + result.getStderr())
                        .contains("checkpoint page changed before replay"));
        consumed("changed-parent-restored", 1);
        assertRows(s.name, List.of());
    }

    @Test
    void restoresATerminalScanWithZeroTrafficAndTheSameCommittedOutput() throws Exception {
        Settings s = new Settings("terminal-savepoint", "tags");
        String row = record(90, ",\"name\":\"final tag\"");
        List<JsonNode> expected = List.of(wanted("tags", null, row));
        program(s.name, List.of(tags(s, null, null, row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(
                        () -> engine.executeJob("/convertkit-terminal.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(s.name, expected));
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
                tasks.submit(
                        () -> engine.restoreJob("/convertkit-terminal.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long before = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > before);
            consumed("terminal-restored", 0);
            assertRows(s.name, expected);
        } finally {
            if (!resumed.isDone()) {
                engine.cancelJob(id);
            }
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void resumesExactPackagedChildPositionAndRejectsChangedParentOrChildPages() throws Exception {
        Settings s = new Settings("probe", "tag_subscribers");
        s.size = 50;
        String[] rows = new String[33];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = record(i + 1, ",\"state\":\"synthetic-raw-record\"");
        }
        ObjectNode parent = tags(s, null, null, record(301, ",\"name\":\"stable parent\""));
        ObjectNode child = tagMembers(s, 301, null, null, rows);
        for (String mode : List.of("resume", "parent-changed", "child-changed")) {
            List<ObjectNode> steps = new ArrayList<>(List.of(parent, child));
            if (mode.equals("parent-changed")) {
                steps.add(tags(s, null, null, record(301, ",\"name\":\"changed parent\"")));
            } else {
                steps.add(parent);
                String[] changed = rows.clone();
                if (mode.equals("child-changed")) {
                    changed[32] = record(33, ",\"state\":\"changed raw suffix\"");
                }
                steps.add(tagMembers(s, 301, null, null, changed));
            }
            String name = "probe-" + mode;
            program(name, steps);
            success(engine.probe(mode));
            consumed(name, steps.size());
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static Settings rotating(String name, String... resources) {
        Settings s = new Settings(name, resources);
        s.auth = "oauth";
        s.file = "/convertkit-rotated.conf";
        return s;
    }

    private void setAccess(String accessToken) throws IOException {
        Path credentials = Files.createTempFile(directory, "mounted-", ".token");
        Files.writeString(credentials, accessToken + "\n");
        engine.install(credentials, "access.token");
    }

    private void ok(Settings s, List<ObjectNode> steps, JsonNode... expected) throws Exception {
        program(s.name, steps);
        success(run(s));
        consumed(s.name, steps.size());
        assertRows(s.name, List.of(expected));
    }

    private static ObjectNode auth(ObjectNode step, String auth) {
        return step.put("auth", auth);
    }

    private static ObjectNode forms(Settings s, String after, String next, String... records)
            throws IOException {
        return list(s, "forms", "forms", "&status=all", after, next, records);
    }

    private static ObjectNode tags(Settings s, String after, String next, String... records)
            throws IOException {
        return list(s, "tags", "tags", "", after, next, records);
    }

    private static ObjectNode tagMembers(
            Settings s, int tag, String after, String next, String... records) throws IOException {
        return list(
                s,
                "tags/" + tag + "/subscribers",
                "subscribers",
                "&status=all&tagged_after=2024-02-29&tagged_before=2024-03-02",
                after,
                next,
                records);
    }

    private static ObjectNode list(
            Settings s,
            String route,
            String root,
            String filters,
            String after,
            String next,
            String... records)
            throws IOException {
        String query = "per_page=" + s.size + filters;
        if (after != null) {
            query += "&after=" + URLEncoder.encode(after, StandardCharsets.UTF_8);
        }
        return get(route, query, page(s.size, root, next, records).toString());
    }

    private static ObjectNode get(String route, String query, String body) {
        return JSON.createObjectNode()
                .put("path", "/v4/" + route)
                .put("query", query)
                .put("response", body);
    }

    private static ObjectNode page(int size, String root, String next, String... rows)
            throws IOException {
        ObjectNode envelope = JSON.createObjectNode();
        ArrayNode records = envelope.putArray(root);
        for (String row : rows) {
            records.add(JSON.readTree(row));
        }
        envelope.putObject("pagination")
                .put("has_previous_page", false)
                .put("has_next_page", next != null)
                .putNull("start_cursor")
                .put("end_cursor", next)
                .put("per_page", size);
        return envelope;
    }

    private static String record(long id, String extra) {
        return "{\"id\":" + id + extra + "}";
    }

    private static JsonNode wanted(String resource, String parent, String record)
            throws IOException {
        JsonNode row = JSON.readTree(record);
        String id =
                resource.equals("current_account")
                        ? row.path("account").path("id").asText()
                        : row.path("id").asText();
        ObjectNode expected =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("id", id)
                        .put("parent_id", parent);
        expected.set("record", row);
        return expected;
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file, id, s.variables()));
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
            assertTrue(parsed.isObject() && parsed.size() == 4 && parsed.has("parent_id"), line);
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
        return engine.executeJob(settings.file, jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        for (String secret :
                List.of(
                        ConvertKitPeer.TOKEN,
                        ConvertKitPeer.OLD_ACCESS,
                        ConvertKitPeer.NEW_ACCESS,
                        ConvertKitPeer.FOREIGN_ACCESS)) {
            assertFalse(output.contains(secret), "credential leaked");
        }
        assertFalse(output.contains("private-provider-message"), "provider payload leaked");
        consumed(settings.name, steps.size());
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
                                "CN=" + hostname,
                                "-ext",
                                "SAN=dns:" + hostname,
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                store.toString(),
                                "-storepass",
                                ConvertKitPeer.PASSWORD,
                                "-keypass",
                                ConvertKitPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, ConvertKitPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return Base64.getEncoder().encodeToString(keys.getCertificate("api").getEncoded());
    }

    /**
     * Holds fixture job settings and their explicit engine arguments.
     *
     * <p>API-key and mounted OAuth configurations select the same datasource options.
     */
    private static final class Settings {
        final String name;
        final String[] resources;
        String trust = ConvertKitIT.trust;
        String auth = "api_key";
        String token = ConvertKitPeer.TOKEN;
        String account = "123";
        String secretFile = "/tmp/convertkit-peer/access.token";
        String start = START;
        String end = END;
        String file = "/convertkit.conf";
        int size = 2;
        int request = 60000;
        int operation = 70000;
        int retries;
        int interval;
        int retryDelay = 120000;
        int bytes = 8388608;
        int maxPages = 10000;
        int scanPages = 100000;

        Settings(String name, String... resources) {
            this.name = name;
            this.resources = resources;
        }

        String[] variables() {
            ArrayNode resourceList = JSON.createArrayNode();
            for (String resource : resources) {
                resourceList.add(resource);
            }
            return new String[] {
                "api.output=" + name,
                "api.auth=" + auth,
                "api.token=" + token,
                "api.account=" + account,
                "api.file=" + secretFile,
                "api.resources=" + resourceList,
                "api.start=" + start,
                "api.end=" + end,
                "api.page_size=" + size,
                "api.certificate=" + trust,
                "api.request_timeout=" + request,
                "api.operation_timeout=" + operation,
                "api.retries=" + retries,
                "api.interval=" + interval,
                "api.retry_delay=" + retryDelay,
                "api.bytes=" + bytes,
                "api.max_pages=" + maxPages,
                "api.scan_pages=" + scanPages
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/convertkit-peer";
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
         * <p>The production API alias resolves to loopback only inside this test container.
         */
        @Override
        protected void executeExtraCommands(GenericContainer<?> container)
                throws IOException, InterruptedException {
            super.executeExtraCommands(container);
            container.withExtraHost(ConvertKitPeer.HOST, "127.0.0.1");
            container.withExtraHost("convertkit-trap.invalid", "127.0.0.1");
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
                stage(container, ConvertKitPeer.class);
                stage(container, ConvertKitRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java ConvertKit fixture", failure);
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
                    ConvertKitPeer.class.getName(),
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
                    ConvertKitRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/convertkit-" + name;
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
