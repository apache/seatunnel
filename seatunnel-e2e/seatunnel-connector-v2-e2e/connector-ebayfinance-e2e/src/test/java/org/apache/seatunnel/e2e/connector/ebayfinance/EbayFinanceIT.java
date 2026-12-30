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
package org.apache.seatunnel.e2e.connector.ebayfinance;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceRecoveryProbe;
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
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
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
 * Verifies native seller-finance OAuth, date slices and signed reads through the Java 11 Zeta
 * engine.
 *
 * <p>Independent TLS fixtures verify raw authentication, native offset traversal and half-open
 * creation windows and fingerprinted page recovery without contacting a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class EbayFinanceIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static String trust, wrongTrust, wrongNameTrust, signingPrivate;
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
                        EbayFinancePeer.SANDBOX_HOST
                                + ",dns:"
                                + EbayFinancePeer.HOST
                                + ",dns:"
                                + EbayFinancePeer.TOKEN_HOST
                                + ",dns:"
                                + EbayFinancePeer.SANDBOX_TOKEN_HOST);
        wrongTrust =
                identity(
                        "untrusted",
                        EbayFinancePeer.SANDBOX_HOST
                                + ",dns:"
                                + EbayFinancePeer.HOST
                                + ",dns:"
                                + EbayFinancePeer.TOKEN_HOST
                                + ",dns:"
                                + EbayFinancePeer.SANDBOX_TOKEN_HOST);
        wrongNameTrust = identity("wrong-name", "unrelated.invalid");
        KeyPairGenerator keys = KeyPairGenerator.getInstance("RSA");
        keys.initialize(2048);
        KeyPair pair = keys.generateKeyPair();
        signingPrivate =
                "-----BEGIN PRIVATE KEY-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(pair.getPrivate().getEncoded())
                        + "\n-----END PRIVATE KEY-----\n";
        Files.write(directory.resolve("signing-public.der"), pair.getPublic().getEncoded());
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
    void readsBothCollectionsAndPreservesNativeTransactionTypesAndCompleteValues()
            throws Exception {
        Settings s = new Settings("both-resources");
        s.resources = null;
        String sale = txn("same-id", FIRST, "SALE", EXTRA),
                refund = txn("same-id", FIRST, "REFUND", EXTRA);
        String payout = payout("pay+/=#", FIRST, EXTRA);
        program(
                s.name,
                List.of(
                        grant(EbayFinancePeer.TOKEN, 7200),
                        page("transactions", 0, null, 200, sale, refund),
                        page("payouts", 0, null, 200, payout)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("transactions", sale),
                        expected("transactions", refund),
                        expected("payouts", payout)));
    }

    @Test
    void keepsSandboxGrantDataAndMarketplaceOnTheirIndependentFixedOrigins() throws Exception {
        Settings s = new Settings("sandbox");
        s.environment = "sandbox";
        s.marketplace = "EBAY_DE";
        String row = txn("sandbox", FIRST, "SALE", EXTRA);
        program(
                s.name,
                List.of(
                        grant(EbayFinancePeer.TOKEN, 7200)
                                .put("host", EbayFinancePeer.SANDBOX_TOKEN_HOST),
                        page("transactions", 0, null, 200, row)
                                .put("host", EbayFinancePeer.SANDBOX_HOST)
                                .put("marketplace", "EBAY_DE")));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("transactions", row)));
    }

    @Test
    void verifiesNativeRsaSignaturesIndependentlyForEachFinanceReadAndRetry() throws Exception {
        Settings s = new Settings("rsa-signatures");
        s.signing = true;
        s.retries = 1;
        String row = txn("signed", FIRST, "SALE", EXTRA);
        program(
                s.name,
                List.of(
                        grant(EbayFinancePeer.TOKEN, 7200),
                        page("transactions", 0, null, 200)
                                .put("signing", true)
                                .put("status", 503)
                                .put("Retry-After", "1"),
                        page("transactions", 0, null, 200, row).put("signing", true)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(expected("transactions", row)));
    }

    @Test
    void appliesExactMillisecondHalfOpenWindowsAndPreservesOptionalTransactionIdentifiers()
            throws Exception {
        String before = txn("before", "2024-02-28T23:59:59.999Z", "SALE", ""),
                lower = txn("lower", "2024-02-29T01:00:00+01:00", "SALE", EXTRA),
                last = txn("last", "2024-02-29T23:59:59.999Z", "SALE", EXTRA),
                upper = txn("upper", LAST, "SALE", "");
        String noId =
                "{\"transactionDate\":\""
                        + FIRST
                        + "\",\"transactionType\":\"ADJUSTMENT\",\"nested\":{\"optional\":null}}";
        Settings s = new Settings("half-open");
        ObjectNode step = page("transactions", 0, null, 200, before, lower, last, upper, noId);
        assertEquals(
                "transactionDate:[2024-02-29T00:00:00.000Z..2024-02-29T23:59:59.999Z]",
                step.path("query").path("filter").asText());
        program(s.name, List.of(grant(EbayFinancePeer.TOKEN, 7200), step));
        success(run(s));
        consumed(s.name, 2);
        assertRows(
                s.name,
                List.of(
                        expected("transactions", lower),
                        expected("transactions", last),
                        expected("transactions", noId)));
    }

    @Test
    void splitsLongerReadsAcrossLeapDayWithoutBoundaryDuplicatesOrUnboundedDateFilters()
            throws Exception {
        Settings s = new Settings("leap-slices");
        s.start = "2024-02-28T00:00:00Z";
        s.end = "2024-03-02T00:00:00Z";
        s.window = 1;
        String a = txn("first", s.start, "SALE", EXTRA),
                b = txn("second", FIRST, "REFUND", EXTRA),
                c = txn("third", LAST, "SALE", EXTRA);
        program(
                s.name,
                List.of(
                        grant(EbayFinancePeer.TOKEN, 7200),
                        slice("transactions", s.start, FIRST, 0, null, 200, a),
                        slice("transactions", FIRST, LAST, 0, null, 200, b),
                        slice("transactions", LAST, s.end, 0, null, 200, c)));
        success(run(s));
        consumed(s.name, 4);
        assertRows(
                s.name,
                List.of(
                        expected("transactions", a),
                        expected("transactions", b),
                        expected("transactions", c)));
    }

    @Test
    void followsNativeNextAcrossShortAndEmptyPagesAndAcceptsExplicitNoContent() throws Exception {
        Settings s = new Settings("short-empty-next");
        String a = txn("a", FIRST, "SALE", EXTRA), b = txn("b", FIRST, "REFUND", EXTRA);
        program(
                s.name,
                List.of(
                        grant(EbayFinancePeer.TOKEN, 7200),
                        page("transactions", 0, 200, 200, a),
                        page("transactions", 200, 400, 200),
                        page("transactions", 400, null, 200, b)));
        success(run(s));
        consumed(s.name, 4);
        assertRows(s.name, List.of(expected("transactions", a), expected("transactions", b)));
        for (String resource : List.of("transactions", "payouts")) {
            Settings empty = new Settings("no-content-" + resource);
            empty.resources = resource;
            program(
                    empty.name,
                    List.of(
                            grant(EbayFinancePeer.TOKEN, 7200),
                            page(resource, 0, null, 200).put("status", 204).put("response", "")));
            success(run(empty));
            consumed(empty.name, 2);
            assertRows(empty.name, List.of());
        }
        Settings total = new Settings("explicit-zero");
        program(
                total.name,
                List.of(
                        grant(EbayFinancePeer.TOKEN, 7200),
                        page("transactions", 0, null, 200).put("response", "{\"total\":0}")));
        success(run(total));
        consumed(total.name, 2);
    }

    @Test
    void enforcesDifferentNativePageCapsForTransactionsAndPayouts() throws Exception {
        for (String resource : List.of("transactions", "payouts")) {
            Settings s = new Settings("native-max-" + resource);
            s.resources = resource;
            s.page = 1000;
            int size = resource.equals("transactions") ? 1000 : 200;
            List<String> rows = new ArrayList<>();
            List<JsonNode> expected = new ArrayList<>();
            for (int i = 0; i < size; i++) {
                String row =
                        resource.equals("transactions")
                                ? txn("t-" + i, FIRST, "SALE", "")
                                : payout("p-" + i, FIRST, "");
                rows.add(row);
                expected.add(expected(resource, row));
            }
            program(
                    s.name,
                    List.of(
                            grant(EbayFinancePeer.TOKEN, 7200),
                            page(resource, 0, null, size, rows.toArray(new String[0]))));
            success(run(s));
            consumed(s.name, 2);
            assertRows(s.name, expected);
        }
        Settings bad = new Settings("invalid-page-size");
        bad.page = 1001;
        fails(bad, List.of(), "page_size");
        Settings overflow = new Settings("server-page-over");
        overflow.page = 1;
        bad(
                overflow,
                List.of(
                        page(
                                "transactions",
                                0,
                                null,
                                1,
                                txn("a", FIRST, "SALE", ""),
                                txn("b", FIRST, "SALE", ""))),
                "page size");
    }

    @Test
    void rejectsNextOriginResourceFilterLimitAndNonadvancingOffsetChangesAtomically()
            throws Exception {
        String path = "/sell/finances/v1/transaction";
        String valid =
                page("transactions", 0, 200, 200, txn("valid-prefix", FIRST, "SALE", EXTRA))
                        .path("response")
                        .asText();
        String[] next = {
            "https://trap.invalid" + path + "?offset=200",
            "http://" + EbayFinancePeer.HOST + path + "?offset=200",
            "https://user@" + EbayFinancePeer.HOST + path + "?offset=200",
            "https://" + EbayFinancePeer.HOST + "/identity/v1/oauth2/token?offset=200",
            "?filter=changed&limit=200&offset=200",
            "?filter="
                    + URLEncoder.encode(filter("transactions", FIRST, LAST), StandardCharsets.UTF_8)
                    + "&limit=1&offset=200",
            "?filter="
                    + URLEncoder.encode(filter("transactions", FIRST, LAST), StandardCharsets.UTF_8)
                    + "&limit=200&offset=0",
            "?filter="
                    + URLEncoder.encode(filter("transactions", FIRST, LAST), StandardCharsets.UTF_8)
                    + "&limit=200&offset=200&offset=400"
        };
        for (int i = 0; i < next.length; i++) {
            ObjectNode value = (ObjectNode) JSON.readTree(valid);
            value.put("next", next[i]);
            bad(
                    new Settings("bad-next-" + i),
                    List.of(
                            page("transactions", 0, null, 200, txn("valid", FIRST, "SALE", EXTRA))
                                    .put("response", value.toString())),
                    "EbayFinance");
        }
        for (String field : List.of("limit", "offset")) {
            ObjectNode value =
                    (ObjectNode)
                            JSON.readTree(
                                    page(
                                                    "transactions",
                                                    0,
                                                    null,
                                                    200,
                                                    txn("a", FIRST, "SALE", EXTRA))
                                            .path("response")
                                            .asText());
            value.put(field, 7);
            bad(
                    new Settings("metadata-" + field),
                    List.of(page("transactions", 0, null, 200).put("response", value.toString())),
                    "response changes " + field);
        }
    }

    @Test
    void boundsLogicalPagesAcrossSlicesBeforeIssuingTheNextNetworkRequest() throws Exception {
        Settings offset = new Settings("page-budget");
        offset.pages = 1;
        bad(offset, List.of(page("transactions", 0, 200, 200)), "max_pages_per_resource");
        Settings slices = new Settings("slice-budget");
        slices.pages = 1;
        slices.window = 1;
        slices.end = "2024-03-02T00:00:00Z";
        bad(
                slices,
                List.of(slice("transactions", FIRST, LAST, 0, null, 200)),
                "max_pages_per_resource");
    }

    @Test
    void validatesCompleteNativeRecordsAndErrorEnvelopesBeforeAnyPrefix() throws Exception {
        for (String raw :
                List.of(
                        "{\"transactionId\":\"bad\"}",
                        "{\"transactionId\":1,\"transactionDate\":\"" + FIRST + "\"}",
                        "{\"transactionDate\":\"2024-02-30T00:00:00Z\"}")) {
            bad(
                    new Settings("bad-record-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(
                            page(
                                    "transactions",
                                    0,
                                    null,
                                    200,
                                    txn("a", FIRST, "SALE", EXTRA),
                                    raw)),
                    "EbayFinance");
        }
        Settings payout = new Settings("payout-no-identity");
        payout.resources = "payouts";
        bad(
                payout,
                List.of(page("payouts", 0, null, 200, "{\"payoutDate\":\"" + FIRST + "\"}")),
                "payoutId");
        for (String raw :
                List.of(
                        "{}",
                        "{\"transactions\":{}}",
                        "{\"transactions\":[],\"total\":-1}",
                        "{\"errors\":[{\"message\":\"private-provider-message\"}]}")) {
            bad(
                    new Settings("bad-envelope-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(page("transactions", 0, null, 200).put("response", raw)),
                    "EbayFinance");
        }
    }

    @Test
    void renewsNativeOpaqueUserTokensByExpiryOrExactlyOneUnauthorizedRead() throws Exception {
        String row = txn("renewed", FIRST, "SALE", EXTRA);
        Settings unauthorized = new Settings("renew-401");
        program(
                unauthorized.name,
                List.of(
                        grant(EbayFinancePeer.TOKEN, 7200),
                        page("transactions", 0, null, 200).put("status", 401),
                        grant(EbayFinancePeer.SECOND_TOKEN, 7200),
                        page("transactions", 0, null, 200, row)
                                .put("bearer", EbayFinancePeer.SECOND_TOKEN)));
        success(run(unauthorized));
        consumed(unauthorized.name, 4);
        assertRows(unauthorized.name, List.of(expected("transactions", row)));
        Settings expiry = new Settings("renew-expiry");
        program(
                expiry.name,
                List.of(
                        grant(EbayFinancePeer.TOKEN, 5),
                        page("transactions", 0, 200, 200).put("delay_ms", 6000),
                        grant(EbayFinancePeer.SECOND_TOKEN, 7200),
                        page("transactions", 200, null, 200, row)
                                .put("bearer", EbayFinancePeer.SECOND_TOKEN)));
        success(run(expiry));
        consumed(expiry.name, 4);
        Settings twice = new Settings("renew-once");
        twice.retries = 3;
        fails(
                twice,
                List.of(
                        grant(EbayFinancePeer.TOKEN, 7200),
                        page("transactions", 0, null, 200).put("status", 401),
                        grant(EbayFinancePeer.SECOND_TOKEN, 7200),
                        page("transactions", 0, null, 200)
                                .put("bearer", EbayFinancePeer.SECOND_TOKEN)
                                .put("status", 401)),
                "401 after renewing");
    }

    @Test
    void neverBlindlyReplaysRefreshPostsAndRejectsInvalidOrAlreadyExpiredTokens() throws Exception {
        for (int status : List.of(400, 401, 403, 408, 500, 502, 503, 504)) {
            Settings s = new Settings("token-status-" + status);
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            grant(EbayFinancePeer.TOKEN, 7200)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "token HTTP " + status);
        }
        Settings disconnected = new Settings("token-disconnect");
        disconnected.retries = 3;
        fails(
                disconnected,
                List.of(grant(EbayFinancePeer.TOKEN, 7200).put("mode", "disconnect")),
                "token request did not complete");
        Settings quota = new Settings("token-quota");
        quota.retries = 1;
        program(
                quota.name,
                List.of(
                        grant(EbayFinancePeer.TOKEN, 7200)
                                .put("status", 429)
                                .put("Retry-After", "1"),
                        grant(EbayFinancePeer.TOKEN, 7200),
                        page("transactions", 0, null, 200)));
        success(run(quota));
        consumed(quota.name, 3);
        delayAtLeast(quota.name, 1000);
        for (String body :
                List.of(
                        "{}",
                        "{\"access_token\":\"bad token\",\"token_type\":\"User Access Token\",\"expires_in\":7200}",
                        "{\"access_token\":\"opaque^#\",\"token_type\":\"User Access Token\",\"expires_in\":0}",
                        "{\"access_token\":\"opaque^#\",\"token_type\":\"User Access Token\",\"expires_in\":1.5}"))
            fails(
                    new Settings("invalid-token-" + Integer.toUnsignedString(body.hashCode())),
                    List.of(grant(EbayFinancePeer.TOKEN, 7200).put("response", body)),
                    "seller token");
        fails(
                new Settings("expired-acquisition"),
                List.of(grant(EbayFinancePeer.TOKEN, 1).put("delay_ms", 1500)),
                "expired during acquisition");
    }

    @Test
    void retriesFiniteDataFailuresAndStopsPermanentResponsesWithoutPayloadLeaks() throws Exception {
        for (int status : List.of(408, 429, 500, 502, 503, 504)) {
            Settings s = new Settings("read-retry-" + status);
            s.retries = 1;
            program(
                    s.name,
                    List.of(
                            grant(EbayFinancePeer.TOKEN, 7200),
                            page("transactions", 0, null, 200)
                                    .put("status", status)
                                    .put("Retry-After", "1"),
                            page("transactions", 0, null, 200)));
            success(run(s));
            consumed(s.name, 3);
        }
        for (int status : List.of(400, 403, 404)) {
            Settings s = new Settings("permanent-" + status);
            s.retries = 3;
            bad(
                    s,
                    List.of(
                            page("transactions", 0, null, 200)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        bad(
                new Settings("redirect"),
                List.of(
                        page("transactions", 0, null, 200)
                                .put("status", 302)
                                .put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void retriesDisconnectedReadsWithinTheCachedTokenAndRejectsOversizedRetryAdvice()
            throws Exception {
        Settings disconnected = new Settings("data-disconnected");
        disconnected.retries = 1;
        program(
                disconnected.name,
                List.of(
                        grant(EbayFinancePeer.TOKEN, 7200),
                        page("transactions", 0, null, 200).put("mode", "disconnect"),
                        page("transactions", 0, null, 200)));
        success(run(disconnected));
        consumed(disconnected.name, 3);
        Settings huge = new Settings("retry-delay-over");
        huge.retries = 3;
        bad(
                huge,
                List.of(
                        page("transactions", 0, null, 200)
                                .put("status", 429)
                                .put("Retry-After", "99999")),
                "server retry delay exceeds");
        Settings date = new Settings("retry-http-date");
        date.retries = 1;
        program(
                date.name,
                List.of(
                        grant(EbayFinancePeer.TOKEN, 7200),
                        page("transactions", 0, null, 200)
                                .put("status", 503)
                                .put("retry_after_date_seconds", 2),
                        page("transactions", 0, null, 200)));
        success(run(date));
        consumed(date.name, 3);
    }

    @Test
    void enforcesExactWireDecodedJsonMediaAndParsingBoundsWithoutSuccessReplay() throws Exception {
        String empty = page("transactions", 0, null, 200).path("response").asText();
        int padding = 1024 - empty.getBytes(StandardCharsets.UTF_8).length - 13;
        String exact =
                empty.substring(0, empty.length() - 1)
                        + ",\"padding\":\""
                        + "x".repeat(padding)
                        + "\"}";
        assertEquals(1024, exact.getBytes(StandardCharsets.UTF_8).length);
        for (String mode : List.of("json", "gzip")) {
            Settings bound = new Settings("exact-cap-" + mode);
            bound.bytes = 1024;
            program(
                    bound.name,
                    List.of(
                            grant(EbayFinancePeer.TOKEN, 7200),
                            page("transactions", 0, null, 200)
                                    .put("response", exact)
                                    .put("mode", mode)));
            success(run(bound));
            consumed(bound.name, 2);
            Settings over = new Settings("over-cap-" + mode);
            over.bytes = 1024;
            over.retries = 3;
            bad(
                    over,
                    List.of(
                            page("transactions", 0, null, 200)
                                    .put(
                                            "response",
                                            exact.substring(0, exact.length() - 2) + "x\"}")
                                    .put("mode", mode)),
                    "max_response_bytes");
        }
        for (boolean chunked : List.of(false, true)) {
            Settings wire = new Settings("wire-stored-" + chunked);
            wire.bytes = 1024;
            wire.retries = 3;
            bad(
                    wire,
                    List.of(
                            page("transactions", 0, null, 200)
                                    .put("response", exact)
                                    .put("mode", "stored_gzip")
                                    .put("chunked", chunked)),
                    "wire response exceeds max_response_bytes");
        }
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings s = new Settings("corrupt-" + mode);
            s.retries = 3;
            bad(s, List.of(page("transactions", 0, null, 200).put("mode", mode)), "EbayFinance");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1"))
            bad(
                    new Settings("media-" + mime.length()),
                    List.of(page("transactions", 0, null, 200).put("mime", mime)),
                    "EbayFinance");
        bad(
                new Settings("invalid-utf8"),
                List.of(
                        page("transactions", 0, null, 200)
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "UTF-8");
        for (String raw :
                List.of("{\"transactions\":[],\"transactions\":[]}", "{\"transactions\":[]} []"))
            bad(
                    new Settings("malformed-json-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(page("transactions", 0, null, 200).put("response", raw)),
                    "JSON");
        bad(
                new Settings("json-depth"),
                List.of(
                        page(
                                "transactions",
                                0,
                                null,
                                200,
                                txn(
                                        "nested",
                                        FIRST,
                                        "SALE",
                                        ",\"extra\":" + "[".repeat(95) + "0" + "]".repeat(95)))),
                "JSON");
    }

    @Test
    void rejectsInvalidScopeMillisecondBoundsAndUnpairedSigningBeforeAnyRequest() throws Exception {
        for (String key :
                List.of(
                        "page_size",
                        "window_days",
                        "max_pages_per_resource",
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
        for (String start : List.of("2024-02-30T00:00:00Z", "2024-02-29T00:00:00.000000001Z")) {
            Settings s = new Settings("bad-start-" + start.length());
            s.start = start;
            fails(s, List.of(), "start_date");
        }
        Settings pair = new Settings("unpaired-signing");
        pair.override = "signing_key_jwe";
        pair.overrideValue = EbayFinancePeer.SIGNING_JWE;
        fails(pair, List.of(), "paired signing");
        Settings invalidKey = new Settings("invalid-signing");
        invalidKey.signing = true;
        invalidKey.override = "signing_private_key";
        invalidKey.overrideValue = "not-a-private-key";
        fails(invalidKey, List.of(), "signing_private_key");
        Settings empty = new Settings("empty-window");
        empty.end = FIRST;
        program(empty.name, List.of());
        success(run(empty));
        consumed(empty.name, 0);
        assertRows(empty.name, List.of());
    }

    @Test
    void maintainsTlsIdentityAndCancelsDuringEitherGrantOrDataBody() throws Exception {
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings name = new Settings("wrong-name");
        name.trust = wrongNameTrust;
        fails(name, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
        for (boolean authenticating : List.of(false, true)) {
            Settings s = new Settings("cancel-" + authenticating);
            List<ObjectNode> steps = new ArrayList<>();
            if (!authenticating) steps.add(grant(EbayFinancePeer.TOKEN, 7200));
            steps.add(
                    authenticating
                            ? grant(EbayFinancePeer.TOKEN, 7200).put("mode", "trickle")
                            : page("transactions", 0, null, 200).put("mode", "trickle"));
            program(s.name, steps);
            String id = jobId();
            Future<Container.ExecResult> running = tasks.submit(() -> s.executeJob(engine, id));
            try {
                Awaitility.await()
                        .atMost(30, TimeUnit.SECONDS)
                        .until(() -> engine.exists(s.name + ".started"));
                success(engine.cancelJob(id));
                running.get(30, TimeUnit.SECONDS);
                Awaitility.await()
                        .atMost(10, TimeUnit.SECONDS)
                        .until(() -> engine.exists(s.name + ".disconnected"));
            } finally {
                engine.touch(s.name + ".release");
                if (!running.isDone()) {
                    engine.cancelJob(id);
                    running.cancel(true);
                }
            }
            consumed(s.name, steps.size());
            assertRows(s.name, List.of());
        }
    }

    @Test
    void restoresACommittedOffsetWithFreshGrantAndRotatedApplicationSecret() throws Exception {
        Settings s = new Settings("offset-savepoint");
        String a = txn("a", FIRST, "SALE", EXTRA), b = txn("b", FIRST, "REFUND", EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                grant(EbayFinancePeer.TOKEN, 7200),
                                page("transactions", 0, 200, 200, a),
                                page("transactions", 200, null, 200, b).put("mode", "partial")));
        assertRows(s.name, List.of(expected("transactions", a)));
        s.secret = "synthetic-rotated-secret";
        program(
                "offset-restored",
                List.of(
                        grant(EbayFinancePeer.TOKEN, 7200).put("secret", s.secret),
                        page("transactions", 200, null, 200, b)));
        success(s.restoreJob(engine, id));
        consumed("offset-restored", 2);
        assertRows(s.name, List.of(expected("transactions", a), expected("transactions", b)));
    }

    @Test
    void restoresThePendingDateSliceWithoutReplayingTheCommittedSlice() throws Exception {
        Settings s = new Settings("slice-savepoint");
        s.window = 1;
        s.end = "2024-03-02T00:00:00Z";
        String a = txn("a", FIRST, "SALE", EXTRA), b = txn("b", LAST, "SALE", EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                grant(EbayFinancePeer.TOKEN, 7200),
                                slice("transactions", FIRST, LAST, 0, null, 200, a),
                                slice("transactions", LAST, s.end, 0, null, 200, b)
                                        .put("mode", "partial")));
        assertRows(s.name, List.of(expected("transactions", a)));
        program(
                "slice-restored",
                List.of(
                        grant(EbayFinancePeer.TOKEN, 7200),
                        slice("transactions", LAST, s.end, 0, null, 200, b)));
        success(s.restoreJob(engine, id));
        consumed("slice-restored", 2);
        assertRows(s.name, List.of(expected("transactions", a), expected("transactions", b)));
    }

    @Test
    void verifiesSerializedPartialReplayFrozenBoundsMutationRejectionAndZeroWork()
            throws Exception {
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-suffix",
                        "reordered-object",
                        "filtered-change",
                        "frozen")) {
            List<String> first = new ArrayList<>();
            for (int i = 1; i <= 33; i++)
                first.add(
                        txn("tx-" + i, FIRST, "SALE", ",\"marker\":\"synthetic-response-record\""));
            boolean filtered = mode.equals("filtered-change") || mode.equals("frozen");
            if (filtered)
                first.add(
                        txn("outside", "2100-01-01T00:00:00Z", "SALE", ",\"marker\":\"outside\""));
            List<String> replay = new ArrayList<>(first);
            if (mode.equals("changed-prefix"))
                replay.set(0, replay.get(0).replace("synthetic-response-record", "changed"));
            if (mode.equals("changed-suffix"))
                replay.set(32, replay.get(32).replace("synthetic-response-record", "changed"));
            if (mode.equals("filtered-change"))
                replay.set(33, replay.get(33).replace("outside", "changed"));
            if (mode.equals("reordered-object"))
                for (int i = 1; i <= 33; i++)
                    replay.set(
                            i - 1,
                            "{\"marker\":\"synthetic-response-record\",\"transactionType\":\"SALE\",\"transactionDate\":\""
                                    + FIRST
                                    + "\",\"transactionId\":\"tx-"
                                    + i
                                    + "\"}");
            List<ObjectNode> steps =
                    new ArrayList<>(
                            List.of(
                                    grant(EbayFinancePeer.TOKEN, 7200),
                                    page("transactions", 0, 50, 50, first.toArray(new String[0])),
                                    grant(EbayFinancePeer.TOKEN, 7200),
                                    page(
                                            "transactions",
                                            0,
                                            50,
                                            50,
                                            replay.toArray(new String[0]))));
            boolean rejected = mode.startsWith("changed-") || mode.equals("filtered-change");
            if (!rejected) steps.add(page("transactions", 50, null, 50));
            program("probe-" + mode, steps);
            success(engine.probe(mode));
            consumed("probe-" + mode, rejected ? 4 : 5);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String txn(String id, String date, String type, String extra) {
        return "{\"transactionId\":"
                + JSON.getNodeFactory().textNode(id)
                + ",\"transactionDate\":"
                + JSON.getNodeFactory().textNode(date)
                + ",\"transactionType\":"
                + JSON.getNodeFactory().textNode(type)
                + extra
                + "}";
    }

    private static String payout(String id, String date, String extra) {
        return "{\"payoutId\":"
                + JSON.getNodeFactory().textNode(id)
                + ",\"payoutDate\":"
                + JSON.getNodeFactory().textNode(date)
                + extra
                + "}";
    }

    private static JsonNode expected(String resource, String raw) throws IOException {
        JsonNode record = JSON.readTree(raw);
        ObjectNode out = JSON.createObjectNode().put("resource", resource);
        JsonNode id = record.path(resource.equals("transactions") ? "transactionId" : "payoutId");
        if (id.isMissingNode() || id.isNull()) out.putNull("id");
        else out.put("id", id.textValue());
        JsonNode type = record.path("transactionType");
        if (resource.equals("transactions") && type.isTextual())
            out.put("transaction_type", type.textValue());
        else out.putNull("transaction_type");
        out.put(
                "record_time",
                OffsetDateTime.parse(
                                record.path(
                                                resource.equals("transactions")
                                                        ? "transactionDate"
                                                        : "payoutDate")
                                        .textValue())
                        .toInstant()
                        .toString());
        out.set("record", record);
        return out;
    }

    private static ObjectNode grant(String token, int seconds) {
        return JSON.createObjectNode()
                .put("host", EbayFinancePeer.TOKEN_HOST)
                .put("path", "/identity/v1/oauth2/token")
                .put("method", "POST")
                .put("grant", true)
                .put(
                        "response",
                        "{\"access_token\":"
                                + JSON.getNodeFactory().textNode(token)
                                + ",\"token_type\":\"User Access Token\",\"expires_in\":"
                                + seconds
                                + "}");
    }

    private static String filter(String resource, String start, String end) {
        DateTimeFormatter f =
                DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'", Locale.ROOT)
                        .withZone(ZoneOffset.UTC);
        return (resource.equals("transactions") ? "transactionDate" : "payoutDate")
                + ":["
                + f.format(Instant.parse(start))
                + ".."
                + f.format(Instant.parse(end).minusMillis(1))
                + "]";
    }

    private static ObjectNode page(
            String resource, int offset, Integer next, int limit, String... rows) {
        return slice(resource, FIRST, LAST, offset, next, limit, rows);
    }

    private static ObjectNode slice(
            String resource,
            String start,
            String end,
            int offset,
            Integer next,
            int limit,
            String... rows) {
        String
                path =
                        "/sell/finances/v1/"
                                + (resource.equals("transactions") ? "transaction" : "payout"),
                filter = filter(resource, start, end);
        ObjectNode response = JSON.createObjectNode().put("offset", offset).put("limit", limit);
        ArrayNode values = response.putArray(resource);
        for (String row : rows) {
            try {
                values.add(JSON.readTree(row));
            } catch (IOException bad) {
                throw new IllegalArgumentException("invalid independent fixture", bad);
            }
        }
        if (next != null)
            response.put(
                    "next",
                    "https://"
                            + EbayFinancePeer.HOST
                            + path
                            + "?filter="
                            + URLEncoder.encode(filter, StandardCharsets.UTF_8)
                            + "&limit="
                            + limit
                            + "&offset="
                            + next);
        ObjectNode step =
                JSON.createObjectNode()
                        .put("host", EbayFinancePeer.HOST)
                        .put("path", path)
                        .put("response", response.toString());
        step.putObject("query")
                .put("filter", filter)
                .put("limit", Integer.toString(limit))
                .put("offset", Integer.toString(offset));
        return step;
    }

    private void bad(Settings s, List<ObjectNode> data, String reason) throws Exception {
        List<ObjectNode> steps = new ArrayList<>();
        steps.add(grant(EbayFinancePeer.TOKEN, 7200));
        steps.addAll(data);
        fails(s, steps, reason);
    }

    @Test
    void restoresATerminalSavepointWithoutAnyAuthenticatedRequestOrDuplicateRows()
            throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/ebayfinance-terminal.conf";
        String row = txn("terminal", FIRST, "SALE", EXTRA);
        program(
                s.name,
                List.of(
                        grant(EbayFinancePeer.TOKEN, 3600),
                        page("transactions", 0, null, 200, row)));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.executeJob(engine, id));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> assertRows(s.name, List.of(expected("transactions", row))));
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
        Future<Container.ExecResult> resumed = tasks.submit(() -> s.restoreJob(engine, id));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-restored", 0);
            assertRows(s.name, List.of(expected("transactions", row)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.executeJob(engine, id));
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
            assertTrue(parsed.isObject() && parsed.size() == 5, line);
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
        return settings.executeJob(engine, jobId());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(EbayFinancePeer.SECRET), "client secret leaked");
        assertFalse(output.contains(EbayFinancePeer.ACCESS_KEY), "access key leaked");
        assertFalse(output.contains(EbayFinancePeer.TOKEN), "bearer token leaked");
        assertFalse(output.contains(EbayFinancePeer.REFRESH_TOKEN), "refresh token leaked");
        assertFalse(output.contains(EbayFinancePeer.SECOND_TOKEN), "renewed bearer token leaked");
        assertFalse(
                output.contains(
                        Base64.getEncoder()
                                .encodeToString(
                                        (EbayFinancePeer.ACCESS_KEY + ":" + EbayFinancePeer.SECRET)
                                                .getBytes(StandardCharsets.US_ASCII))),
                "Basic credentials leaked");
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
                                EbayFinancePeer.PASSWORD,
                                "-keypass",
                                EbayFinancePeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, EbayFinancePeer.PASSWORD.toCharArray());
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
     * Supplies synthetic seller credentials and native options without shell interpolation.
     *
     * <p>Only fixture-owned RSA material is passed to the optional signing path.
     */
    private static final class Settings {
        final String name;
        String trust = EbayFinanceIT.trust,
                config = "/ebayfinance.conf",
                resources = "transactions",
                start = FIRST,
                end = LAST,
                environment = "production",
                marketplace = "EBAY_US",
                secret = EbayFinancePeer.SECRET,
                override;
        Object overrideValue;
        boolean signing;
        int page = 200,
                pages = 10000,
                window = 365,
                bytes = 16777216,
                connect = 10000,
                timeout = 30000,
                operation = 120000,
                retries = 0,
                retryDelay = 60000;

        Settings(String name) {
            this.name = name;
        }

        Container.ExecResult executeJob(Engine engine, String id) throws Exception {
            return runJob(engine, id, false);
        }

        Container.ExecResult restoreJob(Engine engine, String id) throws Exception {
            return runJob(engine, id, true);
        }

        private Container.ExecResult runJob(Engine engine, String id, boolean restore)
                throws Exception {
            // The container discovers plugin names in the resource before it passes CLI variables.
            Path resources = Path.of("src", "test", "resources");
            String template = Files.readString(resources.resolve(config.substring(1)));
            Path jobConfig = Files.createTempFile(resources, "ebayfinance-job-", ".conf");
            try {
                ObjectNode sourceConfig = source();
                JsonNode signingKey = sourceConfig.get("signing_private_key");
                String output = "api.output=" + name;
                String[] variables = {output};
                if (signingKey != null) {
                    // The discovery loader logs the template, so supply the test key only at
                    // launch.
                    sourceConfig.put("signing_private_key", "${api.signing_key}");
                    variables = new String[] {output, "api.signing_key=" + signingKey.asText()};
                }
                Files.writeString(
                        jobConfig,
                        template.replace(
                                "EbayFinance {}", "EbayFinance " + sourceConfig.toString()));
                String resource = "/" + jobConfig.getFileName();
                return restore
                        ? engine.restoreJob(resource, id, variables)
                        : engine.executeJob(resource, id, variables);
            } finally {
                Files.deleteIfExists(jobConfig);
            }
        }

        private ObjectNode source() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("parallelism", 1)
                            .put("plugin_output", "ebayfinance_rows")
                            .put("client_id", EbayFinancePeer.ACCESS_KEY)
                            .put("client_secret", secret)
                            .put("refresh_token", EbayFinancePeer.REFRESH_TOKEN)
                            .put("environment", environment)
                            .put("marketplace_id", marketplace)
                            .put("tls_trust_certificate", trust)
                            .put("page_size", page)
                            .put("max_pages_per_resource", pages)
                            .put("window_days", window)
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
            if (signing)
                source.put("signing_private_key", signingPrivate)
                        .put("signing_key_jwe", EbayFinancePeer.SIGNING_JWE);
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
        private static final String PEER = "/tmp/ebayfinance-peer";
        private final Path fixtures;
        private final HttpClient checkpoints =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        private Engine(Path fixtures) {
            this.fixtures = fixtures;
        }

        /** Passes the job arguments directly to the container without shell interpolation. */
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
            container.withExtraHost(EbayFinancePeer.HOST, "127.0.0.1");
            container.withExtraHost(EbayFinancePeer.SANDBOX_HOST, "127.0.0.1");
            container.withExtraHost(EbayFinancePeer.TOKEN_HOST, "127.0.0.1");
            container.withExtraHost(EbayFinancePeer.SANDBOX_TOKEN_HOST, "127.0.0.1");
            container.withExtraHost("ebayfinance-trap.invalid", "127.0.0.1");
            for (String name :
                    List.of(
                            "signing-public.der",
                            "trusted.p12",
                            "wrong-name.p12",
                            "trusted.pem",
                            "untrusted.pem",
                            "wrong-name.pem")) {
                container.withCopyFileToContainer(
                        MountableFile.forHostPath(fixtures.resolve(name)), PEER + "/" + name);
            }
            try {
                stage(container, EbayFinancePeer.class);
                stage(container, EbayFinanceRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java EbayFinance fixture", failure);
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
                    EbayFinancePeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/ebayfinance.conf",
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
                    EbayFinanceRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/ebayfinance-" + name;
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
