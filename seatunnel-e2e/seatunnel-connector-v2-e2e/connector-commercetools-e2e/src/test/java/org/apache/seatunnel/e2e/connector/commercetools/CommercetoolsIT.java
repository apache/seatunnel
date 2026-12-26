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
package org.apache.seatunnel.e2e.connector.commercetools;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsRecoveryProbe;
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
import java.time.Instant;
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
 * Verifies native Commercetools reads through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>Independent fixtures cover Public, Demo and Pro hosts, whole-object chart records and bounded
 * daily snapshots with checkpoint-safe date advancement.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CommercetoolsIT extends TestSuiteBase {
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
        trust =
                identity(
                        "trusted",
                        CommercetoolsPeer.HOST
                                + ",dns:"
                                + CommercetoolsPeer.AUTH_HOST
                                + ",dns:"
                                + CommercetoolsPeer.SECOND_HOST
                                + ",dns:"
                                + CommercetoolsPeer.SECOND_AUTH_HOST);
        wrongTrust = identity("untrusted", CommercetoolsPeer.HOST);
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

    private static final String LOWER = "2025-01-01T00:00:00Z",
            UPPER = "2025-01-31T00:00:00Z",
            TIME = "2025-01-02T03:04:05Z";
    private static final String EXTRA =
            ",\"version\":9,\"nullable\":null,\"locales\":{\"en\":\"Read only\",\"zh\":\"\u6570\u636e\"},\"money\":{\"type\":\"highPrecision\",\"currencyCode\":\"USD\",\"centAmount\":12345,\"fractionDigits\":8,\"preciseAmount\":12345000000},\"decimal\":123456789012345678.12345678900";

    @Test
    void readsAllFiveResourcesWithTheirMinimumScopesAndExactNativeObjects() throws Exception {
        for (String resource :
                List.of("customers", "discount_codes", "orders", "payments", "products")) {
            Settings s = new Settings("all-" + resource, resource);
            String row = entity("id-001", TIME, EXTRA);
            program(s.name, List.of(auth(s), page(s, null, row)));
            success(run(s));
            consumed(s.name, 2);
            assertRows(s.name, List.of(expected("id-001", TIME, row)));
        }
    }

    @Test
    void pairsGoogleAndAwsApiOriginsWithOnlyTheirCorrespondingAuthAuthority() throws Exception {
        Settings s = new Settings("aws-region", "orders");
        s.region = CommercetoolsPeer.SECOND_REGION;
        String row = entity("order-1", TIME, EXTRA);
        program(s.name, List.of(auth(s), page(s, null, row)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("order-1", TIME, row)));
    }

    @Test
    void acceptsLegacyMatchingCloudRegionAndExplicitReadScopeWithoutBroadeningAccess()
            throws Exception {
        Settings s = new Settings("legacy-region", "products");
        s.region = "us-east-2";
        s.host = "aws";
        s.config = "/commercetools-scope-host.conf";
        s.scope = "view_published_products:test-project";
        String row = entity("product-1", TIME, EXTRA);
        program(s.name, List.of(auth(s), page(s, null, row)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("product-1", TIME, row)));
    }

    @Test
    void traversesMoreThanTenThousandIdsWithoutOffsetOrSkippingEqualModificationTimes()
            throws Exception {
        Settings s = new Settings("over-ten-thousand", "customers");
        s.size = 500;
        s.operation = 120000;
        List<ObjectNode> steps = new ArrayList<>();
        List<JsonNode> wanted = new ArrayList<>();
        steps.add(auth(s));
        String after = null;
        for (int from = 0; from < 10501; from += 500) {
            List<String> rows = new ArrayList<>();
            for (int i = from; i < Math.min(from + 500, 10501); i++) {
                String id = String.format("id-%06d", i), row = entity(id, TIME, "");
                rows.add(row);
                wanted.add(expected(id, TIME, row));
            }
            steps.add(page(s, after, rows.toArray(new String[0])));
            after = String.format("id-%06d", Math.min(from + 499, 10500));
        }
        program(s.name, steps);
        success(run(s));
        consumed(s.name, steps.size());
        assertRows(s.name, wanted);
    }

    @Test
    void continuesFullPagesUntilAnExplicitEmptyResultAndIgnoresCappedTotal() throws Exception {
        Settings s = new Settings("full-empty", "payments");
        String a = entity("A", TIME, ""), b = entity("B", TIME, EXTRA);
        ObjectNode first = page(s, null, a, b);
        first.put(
                "response",
                first.path("response").asText().replace("\"count\":2", "\"total\":1,\"count\":2"));
        program(s.name, List.of(auth(s), first, page(s, "B")));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(expected("A", TIME, a), expected("B", TIME, b)));
    }

    @Test
    void acceptsZeroAndShortPagesButNeverFollowsEmbeddedHyperlinks() throws Exception {
        Settings empty = new Settings("zero-result", "orders");
        program(empty.name, List.of(auth(empty), page(empty, null)));
        success(run(empty));
        consumed(empty.name, 2);
        assertRows(empty.name, List.of());
        Settings s = new Settings("short-with-link", "orders");
        String a = entity("A", TIME, ",\"next\":\"https://commercetools-trap.invalid/private\"");
        program(s.name, List.of(auth(s), page(s, null, a)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("A", TIME, a)));
    }

    @Test
    void normalizesOffsetTimestampsAndKeepsBothInclusiveWindowBoundaries() throws Exception {
        Settings s = new Settings("inclusive-window", "orders");
        s.lower = "2025-01-01T01:00:00+01:00";
        s.upper = "2025-01-31T01:00:00.000+01:00";
        s.size = 3;
        String a = entity("A", "2025-01-01T01:00:00+01:00", EXTRA), b = entity("B", UPPER, "");
        program(s.name, List.of(auth(s), page(s, null, a, b)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("A", LOWER, a), expected("B", UPPER, b)));
    }

    @Test
    void rejectsMalformedPaginationEnvelopesBeforeAnyRowCanCommit() throws Exception {
        Settings template = new Settings("unused", "orders");
        String valid = page(template, null, entity("A", TIME, "")).path("response").asText();
        List<String> bad =
                List.of(
                        "[]",
                        "{}",
                        valid.replace("\"count\":1", "\"count\":0"),
                        valid.replace("\"count\":1", "\"count\":1.5"),
                        valid.replace("\"offset\":0", "\"offset\":2"),
                        valid.replace("\"limit\":2", "\"limit\":1"),
                        valid.replace("\"results\":[", "\"results\":null,\"other\":["));
        for (int i = 0; i < bad.size(); i++) {
            Settings s = new Settings("bad-meta-" + i, "orders");
            fails(s, List.of(auth(s), page(s, null).put("response", bad.get(i))), "Commercetools");
        }
    }

    @Test
    void rejectsUnsafeMissingUnsortedAndDuplicateIdsBeforePublishingTheirPage() throws Exception {
        List<String[]> bad =
                List.of(
                        new String[] {"{}"},
                        new String[] {"{\"id\":7,\"lastModifiedAt\":\"" + TIME + "\"}"},
                        new String[] {entity("bad/id", TIME, "")},
                        new String[] {entity("B", TIME, ""), entity("A", TIME, "")},
                        new String[] {entity("A", TIME, ""), entity("A", TIME, "")});
        for (int i = 0; i < bad.size(); i++) {
            Settings s = new Settings("bad-id-" + i, "orders");
            fails(s, List.of(auth(s), page(s, null, bad.get(i))), "Commercetools");
        }
    }

    @Test
    void rejectsAbsentInvalidAndOutOfWindowModificationTimes() throws Exception {
        for (String time : List.of("invalid", "2024-12-31T23:59:59Z", "2025-01-31T00:00:00.001Z")) {
            Settings s = new Settings("bad-time-" + Math.abs(time.hashCode()), "orders");
            fails(s, List.of(auth(s), page(s, null, entity("A", time, ""))), "Commercetools");
        }
        Settings absent = new Settings("missing-modified", "orders");
        fails(absent, List.of(auth(absent), page(absent, null, "{\"id\":\"A\"}")), "Commercetools");
    }

    @Test
    void rejectsAnIdThatFailsToAdvanceBeyondThePreviousPage() throws Exception {
        Settings s = new Settings("cursor-reversed", "orders");
        s.size = 1;
        String a = entity("A", TIME, "");
        program(s.name, List.of(auth(s), page(s, null, a), page(s, "A", a)));
        Container.ExecResult result = run(s);
        assertNotEquals(0, result.getExitCode());
        assertTrue((result.getStdout() + result.getStderr()).contains("Commercetools"));
        consumed(s.name, 3);
    }

    @Test
    void renewsBeforeExpiryUsingTheNextRequestsSameRegionalScope() throws Exception {
        Settings s = new Settings("expires", "orders");
        s.size = 1;
        String a = entity("A", TIME, ""),
                b = entity("B", TIME, EXTRA),
                next = "synthetic-new-token";
        program(
                s.name,
                List.of(
                        auth(s).put("response", token(CommercetoolsPeer.TOKEN, 1)),
                        page(s, null, a).put("delay_ms", 1200),
                        auth(s).put("response", token(next, 604800)),
                        page(s, "A", b).put("api_token", next),
                        page(s, "B").put("api_token", next)));
        success(run(s));
        consumed(s.name, 5);
        assertRows(s.name, List.of(expected("A", TIME, a), expected("B", TIME, b)));
    }

    @Test
    void refreshesOnceAfter401AndBoundsSecond401OrSingleAttempt() throws Exception {
        Settings s = new Settings("one-refresh", "orders");
        s.attempts = 2;
        String row = entity("A", TIME, ""), next = "synthetic-renewed-token";
        program(
                s.name,
                List.of(
                        auth(s),
                        page(s, null).put("status", 401),
                        auth(s).put("response", token(next, 604800)),
                        page(s, null, row).put("api_token", next)));
        success(run(s));
        consumed(s.name, 4);
        assertRows(s.name, List.of(expected("A", TIME, row)));
        Settings twice = new Settings("second-401", "orders");
        twice.attempts = 3;
        fails(
                twice,
                List.of(
                        auth(twice),
                        page(twice, null).put("status", 401),
                        auth(twice),
                        page(twice, null).put("status", 401)),
                "Commercetools");
        Settings once = new Settings("no-401-budget", "orders");
        fails(once, List.of(auth(once), page(once, null).put("status", 401)), "Commercetools");
    }

    @Test
    void rejectsInvalidTokenTypesExpiryScopeAndOversizedOAuthRepliesBeforeApiReads()
            throws Exception {
        for (String body :
                List.of(
                        "{}",
                        token("", 604800),
                        token("bad token", 604800),
                        token("safe", 0),
                        token("safe", 604801),
                        token("safe", 1).replace("\"expires_in\":1", "\"expires_in\":1.5"),
                        token("safe", 1).replace("Bearer", "Basic"),
                        token("safe", 1).replace("}", ",\"scope\":\"view_orders:other-project\"}"),
                        token("safe", 1)
                                .replace("}", ",\"padding\":\"" + "x".repeat(66000) + "\"}"))) {
            Settings s = new Settings("bad-token-" + Math.abs(body.hashCode()), "orders");
            fails(s, List.of(auth(s).put("response", body)), "Commercetools");
        }
    }

    @Test
    void rejectsAnExpiredTokenBeforeItsFirstUseAndNeverTruncatesAtThePageBudget() throws Exception {
        Settings expired = new Settings("expired-before-use", "orders");
        fails(
                expired,
                List.of(
                        auth(expired)
                                .put("response", token(CommercetoolsPeer.TOKEN, 1))
                                .put("delay_ms", 1200)),
                "Commercetools");
        Settings budget = new Settings("page-budget", "orders");
        budget.pages = 1;
        budget.size = 1;
        program(budget.name, List.of(auth(budget), page(budget, null, entity("A", TIME, ""))));
        Container.ExecResult result = run(budget);
        assertNotEquals(0, result.getExitCode());
        assertTrue((result.getStdout() + result.getStderr()).contains("max_pages"));
        consumed(budget.name, 2);
    }

    @Test
    void neverRefreshesForbiddenReadsOrHidesInaccessibleResources() throws Exception {
        for (int status : new int[] {400, 403, 404}) {
            Settings s = new Settings("denied-" + status, "orders");
            s.attempts = 3;
            fails(
                    s,
                    List.of(
                            auth(s),
                            page(s, null)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "Commercetools");
        }
    }

    @Test
    void honorsFiniteRateLimitsAtBothOAuthAndApiWithoutResettingTheSharedBudget() throws Exception {
        Settings s = new Settings("auth-retry", "orders");
        s.attempts = 2;
        program(
                s.name,
                List.of(
                        auth(s).put("status", 429).put("Retry-After", "1"),
                        auth(s),
                        page(s, null)));
        success(run(s));
        consumed(s.name, 3);
        delayAtLeast(s.name, 1000);
        Settings api = new Settings("api-retry", "orders");
        api.attempts = 2;
        program(
                api.name,
                List.of(
                        auth(api),
                        page(api, null).put("status", 429).put("Retry-After", "1"),
                        page(api, null)));
        success(run(api));
        consumed(api.name, 3);
        List<String> times = engine.lines(api.name + ".times");
        assertTrue(Long.parseLong(times.get(2)) - Long.parseLong(times.get(1)) >= 1000);
        Settings budget = new Settings("shared-budget", "orders");
        budget.attempts = 2;
        budget.operation = 2000;
        fails(
                budget,
                List.of(
                        auth(budget).put("delay_ms", 1200),
                        page(budget, null).put("status", 429).put("Retry-After", "1")),
                "Commercetools");
    }

    @Test
    void retriesTransientReadAndExplicitOAuthResponsesOnlyWithinAttemptCaps() throws Exception {
        Settings s = new Settings("transient", "orders");
        s.attempts = 2;
        program(
                s.name,
                List.of(
                        auth(s).put("status", 503),
                        auth(s),
                        page(s, null).put("status", 503),
                        page(s, null)));
        success(run(s));
        consumed(s.name, 4);
        Settings exhausted = new Settings("auth-exhausted", "orders");
        exhausted.attempts = 2;
        fails(
                exhausted,
                List.of(auth(exhausted).put("status", 503), auth(exhausted).put("status", 503)),
                "Commercetools");
    }

    @Test
    void neverReplaysAnUnknownOAuthOutcomeButCanRetryAnInterruptedRead() throws Exception {
        Settings grant = new Settings("unknown-oauth-outcome", "orders");
        grant.attempts = 3;
        fails(
                grant,
                List.of(auth(grant).put("mode", "disconnect")),
                "OAuth exchange interrupted before a response");
        Settings read = new Settings("interrupted-read", "orders");
        read.attempts = 2;
        program(
                read.name,
                List.of(auth(read), page(read, null).put("mode", "disconnect"), page(read, null)));
        success(run(read));
        consumed(read.name, 3);
        assertRows(read.name, List.of());
    }

    @Test
    void enforcesQueryAndScopeValidationBeforeContactingEitherAuthority() throws Exception {
        for (String region : List.of("evil.invalid", "us-east-1.aws", "europe-west1")) {
            Settings s = new Settings("bad-region-" + Math.abs(region.hashCode()), "orders");
            s.region = region;
            fails(s, List.of(), "region");
        }
        Settings scope = new Settings("wrong-scope", "orders");
        scope.config = "/commercetools-scope.conf";
        scope.scope = "view_orders:foreign-project";
        fails(scope, List.of(), "scope");
        Settings cloud = new Settings("wrong-cloud", "orders");
        cloud.config = "/commercetools-host.conf";
        cloud.host = "aws";
        fails(cloud, List.of(), "host");
        for (String project : List.of("../p", "x", "bad/project")) {
            Settings s = new Settings("project-" + Math.abs(project.hashCode()), "orders");
            s.project = project;
            fails(s, List.of(), "project_key");
        }
        Settings client = new Settings("client-colon", "orders");
        client.client = "id:secret";
        fails(client, List.of(), "client_id");
        Settings secret = new Settings("secret-space", "orders");
        secret.secret = "with space";
        fails(secret, List.of(), "client_secret");
        Settings inverted = new Settings("inverted", "orders");
        inverted.upper = "2024-01-01T00:00:00Z";
        fails(inverted, List.of(), "end_date");
        Settings precision = new Settings("date-nanos", "orders");
        precision.lower = "2025-01-01T00:00:00.000000001Z";
        fails(precision, List.of(), "start_date");
        Settings limit = new Settings("page-limit", "orders");
        limit.size = 501;
        fails(limit, List.of(), "page_size");
    }

    @Test
    void keepsCompressedPrecisionAndRejectsWireDecodedOrMalformedJsonBodies() throws Exception {
        Settings s = new Settings("gzip", "orders");
        String row = entity("A", TIME, EXTRA);
        program(s.name, List.of(auth(s), page(s, null, row).put("mode", "gzip")));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("A", TIME, row)));
        for (String mode : List.of("json", "gzip")) {
            Settings small = new Settings("oversize-" + mode, "orders");
            small.bytes = 1024;
            fails(
                    small,
                    List.of(
                            auth(small),
                            page(
                                            small,
                                            null,
                                            entity(
                                                    "A",
                                                    TIME,
                                                    ",\"padding\":\"" + "x".repeat(4096) + "\""))
                                    .put("mode", mode)),
                    "Commercetools");
        }
        for (String bad :
                List.of(
                        "{broken",
                        page(s, null).path("response").asText() + " {}",
                        page(s, null)
                                .path("response")
                                .asText()
                                .replace("\"count\":0", "\"count\":0,\"count\":0"))) {
            Settings invalid = new Settings("json-" + Math.abs(bad.hashCode()), "orders");
            fails(
                    invalid,
                    List.of(auth(invalid), page(invalid, null).put("response", bad)),
                    "Commercetools");
        }
    }

    @Test
    void rejectsUntrustedOrWrongNameCertificatesAndBothAuthAndApiRedirects() throws Exception {
        Settings ca = new Settings("wrong-ca", "orders");
        ca.trust = wrongTrust;
        fails(ca, List.of(), "Commercetools");
        selectIdentity("wrong-name");
        try {
            Settings san = new Settings("wrong-san", "orders");
            san.trust = wrongNameTrust;
            fails(san, List.of(), "Commercetools");
        } finally {
            selectIdentity("trusted");
        }
        Settings oauth = new Settings("auth-redirect", "orders");
        fails(
                oauth,
                List.of(auth(oauth).put("status", 302).put("mode", "redirect")),
                "Commercetools");
        Settings api = new Settings("api-redirect", "orders");
        fails(
                api,
                List.of(auth(api), page(api, null).put("status", 302).put("mode", "redirect")),
                "Commercetools");
    }

    @Test
    void boundsContinuousApiTrafficAndCancelsEitherAuthorityWithoutPartialRows() throws Exception {
        Settings deadline = new Settings("deadline", "orders");
        deadline.request = 2000;
        deadline.operation = 3000;
        fails(
                deadline,
                List.of(auth(deadline), page(deadline, null).put("mode", "trickle")),
                "Commercetools");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(deadline.name + ".disconnect"));
        for (boolean oauth : new boolean[] {true, false}) {
            Settings s = new Settings("cancel-" + (oauth ? "auth" : "api"), "orders");
            List<ObjectNode> steps =
                    oauth
                            ? List.of(auth(s).put("mode", "trickle"))
                            : List.of(auth(s), page(s, null).put("mode", "trickle"));
            program(s.name, steps);
            String id = jobId();
            Future<Container.ExecResult> running =
                    tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
            try {
                Awaitility.await()
                        .atMost(30, TimeUnit.SECONDS)
                        .until(() -> engine.exists(s.name + ".started"));
                success(engine.cancelJob(id));
                running.get(30, TimeUnit.SECONDS);
                Awaitility.await()
                        .atMost(10, TimeUnit.SECONDS)
                        .until(() -> engine.exists(s.name + ".disconnect"));
                consumed(s.name, steps.size());
                assertRows(s.name, List.of());
            } finally {
                if (!running.isDone()) {
                    engine.cancelJob(id);
                    running.cancel(true);
                }
            }
        }
    }

    @Test
    void restoresAnIdPageWithNewOAuthWithoutReopeningCommittedRows() throws Exception {
        Settings s = new Settings("page-savepoint", "orders");
        s.size = 1;
        String a = entity("A", TIME, ""), b = entity("B", TIME, EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(auth(s), page(s, null, a), page(s, "A", b).put("mode", "partial")));
        assertRows(s.name, List.of(expected("A", TIME, a)));
        program("page-restored", List.of(auth(s), page(s, "A", b), page(s, "B")));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("page-restored", 3);
        assertRows(s.name, List.of(expected("A", TIME, a), expected("B", TIME, b)));
    }

    @Test
    void restoresATerminalSourceWithoutAuthenticatedTrafficOrDuplicateCommittedRows()
            throws Exception {
        Settings s = new Settings("terminal-savepoint", "orders");
        String row = entity("A", TIME, EXTRA);
        List<JsonNode> wanted = List.of(expected("A", TIME, row));
        program(s.name, List.of(auth(s), page(s, null, row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(
                        () -> engine.executeJob("/commercetools-terminal.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(s.name, wanted));
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, 2);
        program("terminal-restored", List.of());
        Future<Container.ExecResult> resumed =
                tasks.submit(
                        () -> engine.restoreJob("/commercetools-terminal.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-restored", 0);
            assertRows(s.name, wanted);
        } finally {
            if (!resumed.isDone()) {
                engine.cancelJob(id);
            }
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void serializes32Of33NativeRecordsAndRejectsChangedReplayOrInvalidScope() throws Exception {
        Settings s = new Settings("probe-unused", "orders");
        s.size = 50;
        List<String> rows = new ArrayList<>();
        for (int i = 0; i < 33; i++)
            rows.add(
                    entity(
                            String.format("id-%03d", i),
                            TIME,
                            ",\"description\":\"synthetic-response-record\""));
        for (String mode : List.of("resume", "changed-prefix", "changed-suffix", "frozen")) {
            List<String> replay = new ArrayList<>(rows);
            if (mode.startsWith("changed")) {
                int at = mode.equals("changed-prefix") ? 0 : 32;
                replay.set(at, replay.get(at).replace("synthetic-response-record", "changed"));
            }
            String name = "probe-" + mode;
            program(
                    name,
                    List.of(
                            auth(s),
                            page(s, null, rows.toArray(new String[0])),
                            auth(s),
                            page(s, null, replay.toArray(new String[0]))));
            success(engine.probe(mode));
            consumed(name, 4);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String entity(String id, String modified, String extra) {
        return "{\"id\":\"" + id + "\",\"lastModifiedAt\":\"" + modified + "\"" + extra + "}";
    }

    private static String token(String value, int seconds) {
        return "{\"access_token\":\""
                + value
                + "\",\"token_type\":\"Bearer\",\"expires_in\":"
                + seconds
                + "}";
    }

    private static String actualRegion(Settings s) {
        return s.region.equals("us-east-2") ? "us-east-2.aws" : s.region;
    }

    private static String route(String resource) {
        return resource.equals("discount_codes") ? "discount-codes" : resource;
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    private static ObjectNode auth(Settings s) {
        String scope = s.scope == null ? "view_" + s.resource + ":" + s.project : s.scope;
        return JSON.createObjectNode()
                .put("oauth", true)
                .put("host", "auth." + actualRegion(s) + ".commercetools.com")
                .put("path", "/oauth/token")
                .put("query", "")
                .put("form", "grant_type=client_credentials&scope=" + encode(scope))
                .put("response", token(CommercetoolsPeer.TOKEN, 604800));
    }

    private static ObjectNode page(Settings s, String after, String... rows) {
        String where =
                "lastModifiedAt >= :start and lastModifiedAt <= :end"
                        + (after == null ? "" : " and id > :lastId");
        String query =
                "sort="
                        + encode("id asc")
                        + "&limit="
                        + s.size
                        + "&withTotal=false&where="
                        + encode(where)
                        + "&var.start="
                        + encode(Instant.parse(LOWER).toString())
                        + "&var.end="
                        + encode(Instant.parse(UPPER).toString())
                        + (after == null ? "" : "&var.lastId=" + encode(after));
        return JSON.createObjectNode()
                .put("oauth", false)
                .put("host", "api." + actualRegion(s) + ".commercetools.com")
                .put("path", "/" + s.project + "/" + route(s.resource))
                .put("query", query)
                .put(
                        "response",
                        "{\"limit\":"
                                + s.size
                                + ",\"offset\":0,\"count\":"
                                + rows.length
                                + ",\"results\":["
                                + String.join(",", rows)
                                + "]}");
    }

    private static JsonNode expected(String id, String modified, String payload)
            throws IOException {
        ObjectNode row =
                JSON.createObjectNode().put("entity_id", id).put("last_modified_at", modified);
        row.set("data", JSON.readTree(payload));
        return row;
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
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
            assertTrue(parsed.isObject() && parsed.size() == 3, line);
            assertTrue(parsed.path("data").isTextual(), line);
            ObjectNode row = (ObjectNode) parsed;
            row.set("data", JSON.readTree(parsed.path("data").textValue()));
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
        return engine.executeJob(settings.file(), jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(CommercetoolsPeer.TOKEN), "access token leaked");
        assertFalse(output.contains(CommercetoolsPeer.SECRET), "client secret leaked");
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
                                CommercetoolsPeer.PASSWORD,
                                "-keypass",
                                CommercetoolsPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CommercetoolsPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/commercetools-peer/" + name + ".pem";
    }

    /**
     * Supplies regional read credentials and bounded source options as separate arguments.
     *
     * <p>Each integration job uses an independent synthetic output directory and request script.
     */
    private static final class Settings {
        final String name, resource;
        String region = CommercetoolsPeer.REGION,
                client = CommercetoolsPeer.CLIENT,
                secret = CommercetoolsPeer.SECRET;
        String project = "test-project", scope, host, trust = CommercetoolsIT.trust;
        String lower = LOWER, upper = UPPER, config = "/commercetools.conf";
        int request = 60000,
                operation = 70000,
                attempts = 1,
                bytes = 8388608,
                size = 2,
                pages = 10000;

        Settings(String name, String resource) {
            this.name = name;
            this.resource = resource;
        }

        String file() {
            return config;
        }

        String[] variables() {
            List<String> values =
                    new ArrayList<>(
                            List.of(
                                    "api.output=" + name,
                                    "api.resource=" + resource,
                                    "api.region=" + region,
                                    "api.client=" + client,
                                    "api.secret=" + secret,
                                    "api.project=" + project,
                                    "api.start=" + lower,
                                    "api.end=" + upper,
                                    "api.certificate=" + trust,
                                    "api.read_timeout=" + request,
                                    "api.deadline=" + operation,
                                    "api.attempts=" + attempts,
                                    "api.bytes=" + bytes,
                                    "api.page_size=" + size,
                                    "api.pages=" + pages));
            if (scope != null) values.add("api.scope=" + scope);
            if (host != null) values.add("api.host=" + host);
            return values.toArray(new String[0]);
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/commercetools-peer";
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
            container.withExtraHost(CommercetoolsPeer.HOST, "127.0.0.1");
            container.withExtraHost(CommercetoolsPeer.AUTH_HOST, "127.0.0.1");
            container.withExtraHost(CommercetoolsPeer.SECOND_HOST, "127.0.0.1");
            container.withExtraHost(CommercetoolsPeer.SECOND_AUTH_HOST, "127.0.0.1");
            container.withExtraHost("commercetools-trap.invalid", "127.0.0.1");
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
                stage(container, CommercetoolsPeer.class);
                stage(container, CommercetoolsRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Commercetools fixture", failure);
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
                    CommercetoolsPeer.class.getName(),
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
                    CommercetoolsRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/commercetools-" + name;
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
