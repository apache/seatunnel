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
package org.apache.seatunnel.e2e.connector.dwolla;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.dwolla.DwollaRecoveryProbe;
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
 * Verifies native Dwolla HAL scans and client-credentials authentication through the real Java 11
 * Zeta engine.
 *
 * <p>Independent TLS fixtures verify raw authentication, native keyset traversal and half-open
 * update windows and fingerprinted page recovery without contacting a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DwollaIT extends TestSuiteBase {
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
        trust = identity("trusted", DwollaPeer.SANDBOX_HOST + ",dns:" + DwollaPeer.HOST);
        wrongTrust = identity("untrusted", DwollaPeer.SANDBOX_HOST + ",dns:" + DwollaPeer.HOST);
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
    private static final String C1 = "00000000-0000-4000-8000-000000000001",
            C2 = "00000000-0000-4000-8000-000000000002";
    private static final String EXTRA =
            ",\"nullable\":null,\"nested\":{\"array\":[false,null,[1,2]]},\"amount\":123456789012345678.12345678900,\"label\":\"数据\"";

    @Test
    void readsAllFiveNativeResourcesWithSeparateBasicGrantAndBearerHalRequests() throws Exception {
        Settings s = new Settings("all-five");
        s.resources = null;
        String old = entity(C1, "2010-01-01T00:00:00Z", EXTRA),
                fresh = entity(C2, FIRST, EXTRA),
                fund1 = entity("fund-one", FIRST, EXTRA),
                fund2 = entity("fund-two", FIRST, EXTRA),
                event = entity("event-one", FIRST, EXTRA),
                partner = entity("partner-one", FIRST, EXTRA),
                directory =
                        "{\"id\":\"01\",\"name\":\"Industry\",\"_embedded\":{\"industry-classifications\":[{\"id\":\"0111\",\"name\":\"Agriculture\"}]}}";
        program(
                s.name,
                List.of(
                        grant(DwollaPeer.TOKEN, 3600),
                        page("customers", 0L, null, 25, old, fresh),
                        page("customers", 0L, null, 25, old, fresh),
                        funding(C1, null, null, 25, fund1),
                        funding(C2, null, null, 25, fund2),
                        page("events", 0L, null, 25, event),
                        page("exchange_partners", null, null, 25, partner),
                        page("business-classifications", null, null, 25, directory)));
        success(run(s));
        consumed(s.name, 8);
        assertRows(
                s.name,
                List.of(
                        expected("customers", null, fresh),
                        expected("funding_sources", C1, fund1),
                        expected("funding_sources", C2, fund2),
                        expected("events", null, event),
                        expected("exchange_partners", null, partner),
                        expected("business-classifications", null, directory)));
    }

    @Test
    void usesTheSandboxOriginForBothGrantAndDataWithoutCrossingIntoProduction() throws Exception {
        Settings s = new Settings("sandbox");
        s.environment = "sandbox";
        String raw = entity(C1, FIRST, EXTRA);
        program(
                s.name,
                List.of(
                        grant(DwollaPeer.TOKEN, 3600).put("host", DwollaPeer.SANDBOX_HOST),
                        page("customers", 0L, null, 25, raw).put("host", DwollaPeer.SANDBOX_HOST)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("customers", null, raw)));
    }

    @Test
    void enumeratesOldCustomerParentsSoNewFundingInsideTheWindowIsNotLost() throws Exception {
        Settings s = new Settings("old-parent");
        s.resources = "funding_sources";
        String old = entity(C1, "2010-01-01T00:00:00Z", EXTRA),
                fund = entity("new-funding", FIRST, EXTRA);
        program(
                s.name,
                List.of(
                        grant(DwollaPeer.TOKEN, 3600),
                        page("customers", 0L, null, 25, old),
                        funding(C1, null, null, 25, fund)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(expected("funding_sources", C1, fund)));
    }

    @Test
    void appliesHalfOpenExactInstantsWhileAlwaysReadingTheFullClassificationDirectory()
            throws Exception {
        Settings s = new Settings("half-open");
        String before = entity(C1, "2024-02-28T23:59:59.999999999Z", ""),
                lower = entity(C2, "2024-02-29T01:00:00+01:00", EXTRA),
                upper = entity(uuid(3), LAST, ""),
                nano = entity(uuid(4), "2024-02-29T23:59:59.999999999Z", EXTRA);
        program(
                s.name,
                List.of(
                        grant(DwollaPeer.TOKEN, 3600),
                        page("customers", 0L, null, 25, before, lower, upper, nano)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(
                s.name,
                List.of(expected("customers", null, lower), expected("customers", null, nano)));
        Settings equal = new Settings("directory-empty-window");
        equal.resources = "customers,business-classifications";
        equal.end = FIRST;
        String directory = "{\"id\":\"01\",\"_embedded\":{\"industry-classifications\":[]}}";
        program(
                equal.name,
                List.of(
                        grant(DwollaPeer.TOKEN, 3600),
                        page("business-classifications", null, null, 25, directory)));
        success(run(equal));
        consumed(equal.name, 2);
        assertRows(equal.name, List.of(expected("business-classifications", null, directory)));
    }

    @Test
    void followsHalOffsetsAcrossShortAndEmptyPagesWithoutInventedDateQueries() throws Exception {
        Settings s = new Settings("hal-pages");
        String a = entity(C1, FIRST, EXTRA), b = entity(C2, FIRST, EXTRA);
        program(
                s.name,
                List.of(
                        grant(DwollaPeer.TOKEN, 3600),
                        page("customers", 0L, 25L, 25, a),
                        page("customers", 25L, 50L, 25),
                        page("customers", 50L, null, 25, b)));
        success(run(s));
        consumed(s.name, 4);
        assertRows(s.name, List.of(expected("customers", null, a), expected("customers", null, b)));
        Settings explicitZero = new Settings("explicit-total-zero");
        program(
                explicitZero.name,
                List.of(
                        grant(DwollaPeer.TOKEN, 3600),
                        page("customers", 0L, null, 25).put("response", "{\"total\":0}")));
        success(run(explicitZero));
        consumed(explicitZero.name, 2);
        assertRows(explicitZero.name, List.of());
    }

    @Test
    void honorsTheExactTwoHundredPageBoundAndIndependentRawRowLimit() throws Exception {
        Settings s = new Settings("page-two-hundred");
        s.page = 200;
        List<String> rows = new ArrayList<>();
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 1; i <= 200; i++) {
            String raw = entity(uuid(i), FIRST, "");
            rows.add(raw);
            wanted.add(expected("customers", null, raw));
        }
        program(
                s.name,
                List.of(
                        grant(DwollaPeer.TOKEN, 3600),
                        page("customers", 0L, 200L, 200, rows.toArray(new String[0])),
                        page("customers", 200L, null, 200)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, wanted);
        Settings over = new Settings("page-size-over");
        over.page = 201;
        fails(over, List.of(), "page_size");
        Settings cap = new Settings("raw-row-limit");
        cap.maxRows = 1;
        bad(
                cap,
                List.of(page("customers", 0L, null, 25, rows.get(0), rows.get(1))),
                "row or page size limit");
    }

    @Test
    void renewsAnExpiredTokenAndARejectedBearerOnlyOnceUsingTheSameReadCursor() throws Exception {
        String raw = entity(C1, FIRST, EXTRA);
        Settings unauthorized = new Settings("renew-401");
        program(
                unauthorized.name,
                List.of(
                        grant(DwollaPeer.TOKEN, 3600),
                        page("customers", 0L, null, 25).put("status", 401),
                        grant(DwollaPeer.SECOND_TOKEN, 3600),
                        page("customers", 0L, null, 25, raw)
                                .put("bearer", DwollaPeer.SECOND_TOKEN)));
        success(run(unauthorized));
        consumed(unauthorized.name, 4);
        assertRows(unauthorized.name, List.of(expected("customers", null, raw)));
        Settings expired = new Settings("renew-expiry");
        program(
                expired.name,
                List.of(
                        grant(DwollaPeer.TOKEN, 5),
                        page("customers", 0L, 25L, 25, raw).put("delay_ms", 6000),
                        grant(DwollaPeer.SECOND_TOKEN, 3600),
                        page("customers", 25L, null, 25).put("bearer", DwollaPeer.SECOND_TOKEN)));
        success(run(expired));
        consumed(expired.name, 4);
        assertRows(expired.name, List.of(expected("customers", null, raw)));
        Settings twice = new Settings("renew-401-once");
        twice.retries = 3;
        fails(
                twice,
                List.of(
                        grant(DwollaPeer.TOKEN, 3600),
                        page("customers", 0L, null, 25).put("status", 401),
                        grant(DwollaPeer.SECOND_TOKEN, 3600),
                        page("customers", 0L, null, 25)
                                .put("status", 401)
                                .put("bearer", DwollaPeer.SECOND_TOKEN)),
                "HTTP 401 after renewing");
    }

    @Test
    void neverBlindlyReplaysTokenPostsAfterPermanentOrUnknownOutcomes() throws Exception {
        for (int status : List.of(400, 401, 403, 408, 500, 502, 503, 504)) {
            Settings s = new Settings("token-status-" + status);
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            grant(DwollaPeer.TOKEN, 3600)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "token HTTP " + status);
        }
        Settings disconnected = new Settings("token-disconnect");
        disconnected.retries = 3;
        fails(
                disconnected,
                List.of(grant(DwollaPeer.TOKEN, 3600).put("mode", "disconnect")),
                "application token request did not complete");
        Settings throttled = new Settings("token-quota");
        throttled.retries = 1;
        program(
                throttled.name,
                List.of(
                        grant(DwollaPeer.TOKEN, 3600).put("status", 429).put("Retry-After", "1"),
                        grant(DwollaPeer.TOKEN, 3600),
                        page("customers", 0L, null, 25)));
        success(run(throttled));
        consumed(throttled.name, 3);
        delayAtLeast(throttled.name, 900);
        assertRows(throttled.name, List.of());
    }

    @Test
    void rejectsInvalidOrAlreadyExpiredGrantBodiesBeforeSendingAnyBearerRequest() throws Exception {
        String[] invalid = {
            "{}",
            "[]",
            "{\"access_token\":\"x\",\"token_type\":\"mac\",\"expires_in\":3600}",
            "{\"access_token\":\"unsafe\\r\\nheader\",\"token_type\":\"bearer\",\"expires_in\":3600}",
            "{\"access_token\":\"x\",\"token_type\":\"Bearer\",\"expires_in\":0}",
            "{\"access_token\":\"x\",\"token_type\":\"Bearer\",\"expires_in\":1.0}",
            "{\"access_token\":\"x\",\"token_type\":\"Bearer\",\"expires_in\":86401}"
        };
        for (int i = 0; i < invalid.length; i++) {
            Settings s = new Settings("bad-grant-" + i);
            s.retries = 3;
            fails(
                    s,
                    List.of(grant(DwollaPeer.TOKEN, 3600).put("response", invalid[i])),
                    "application token");
        }
        fails(
                new Settings("grant-expired-during-acquisition"),
                List.of(grant(DwollaPeer.TOKEN, 1).put("delay_ms", 1500)),
                "token expired during acquisition");
    }

    @Test
    void retriesReadOnlyDataFailuresWithinTheExistingGrantAndStopsPermissionErrors()
            throws Exception {
        String raw = entity(C1, FIRST, EXTRA);
        for (int status : List.of(408, 429, 500, 502, 503, 504)) {
            Settings s = new Settings("data-retry-" + status);
            s.retries = 1;
            program(
                    s.name,
                    List.of(
                            grant(DwollaPeer.TOKEN, 3600),
                            page("customers", 0L, null, 25)
                                    .put("status", status)
                                    .put("Retry-After", status == 429 ? "1" : "0"),
                            page("customers", 0L, null, 25, raw)));
            success(run(s));
            consumed(s.name, 3);
            assertRows(s.name, List.of(expected("customers", null, raw)));
        }
        for (int status : List.of(400, 403, 404)) {
            Settings s = new Settings("data-permanent-" + status);
            s.retries = 3;
            bad(
                    s,
                    List.of(
                            page("customers", 0L, null, 25)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        bad(
                new Settings("redirect"),
                List.of(page("customers", 0L, null, 25).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void rejectsHalContinuationAndFundingParentScopeChangesBeforePublishing() throws Exception {
        String raw = entity(C1, FIRST, EXTRA);
        String[] hrefs = {
            "https://dwolla-trap.invalid/customers?limit=25&offset=25",
            "https://api-sandbox.dwolla.com/customers?limit=25&offset=25",
            "http://api.dwolla.com/customers?limit=25&offset=25",
            "https://user:password@api.dwolla.com/customers?limit=25&offset=25",
            "https://api.dwolla.com/events?limit=25&offset=25",
            "https://api.dwolla.com/customers?limit=24&offset=25",
            "https://api.dwolla.com/customers?limit=25&offset=0",
            "https://api.dwolla.com/customers?limit=25&offset=25&secret=private-provider-message",
            "https://api.dwolla.com/customers?limit=25&offset=25&offset=50"
        };
        for (int i = 0; i < hrefs.length; i++) {
            ObjectNode step = page("customers", 0L, null, 25, raw);
            JsonNode response = JSON.readTree(step.path("response").asText());
            ((ObjectNode) response).putObject("_links").putObject("next").put("href", hrefs[i]);
            step.put("response", response.toString());
            bad(new Settings("bad-hal-" + i), List.of(step), "Dwolla");
        }
        Settings funding = new Settings("wrong-funding-parent");
        funding.resources = "funding_sources";
        String child =
                entity(
                        "fund-one",
                        FIRST,
                        ",\"_links\":{\"customer\":{\"href\":\"https://api.dwolla.com/customers/"
                                + C2
                                + "\"}}");
        bad(
                funding,
                List.of(page("customers", 0L, null, 25, raw), funding(C1, null, null, 25, child)),
                "Dwolla");
    }

    @Test
    void validatesEveryDatedRecordAndTheCompleteHalEnvelopeBeforeEmittingAnyPrefix()
            throws Exception {
        String[] invalid = {
            "{\"id\":\"" + C2 + "\"}",
            "{\"id\":\"" + C2 + "\",\"created\":null}",
            entity(C2, "2024-02-30T00:00:00Z", ""),
            entity(C2, "2024-02-29", ""),
            "{\"id\":123,\"created\":\"2024-02-29T00:00:00Z\"}",
            entity("../token", FIRST, "")
        };
        for (int i = 0; i < invalid.length; i++)
            bad(
                    new Settings("invalid-row-" + i),
                    List.of(page("customers", 0L, null, 25, entity(C1, FIRST, ""), invalid[i])),
                    "Dwolla");
        for (String raw :
                List.of(
                        "{}",
                        "{\"total\":1}",
                        "{\"total\":-1}",
                        "{\"_embedded\":{\"customers\":null}}",
                        "{\"_embedded\":{\"customers\":[null]}}")) {
            Settings s = new Settings("bad-envelope-" + Integer.toUnsignedString(raw.hashCode()));
            bad(s, List.of(page("customers", 0L, null, 25).put("response", raw)), "Dwolla");
        }
    }

    @Test
    void boundsDecodedAndWireBytesAndRejectsCorruptSuccessfulRepliesWithoutReplay()
            throws Exception {
        String prefix = "{\"id\":\"" + C1 + "\",\"created\":\"2024-02-29T00:00:00Z\",\"text\":\"数据",
                suffix = "\"}";
        int pad =
                1024
                        - page("customers", 0L, null, 25, prefix + suffix)
                                .path("response")
                                .asText()
                                .getBytes(StandardCharsets.UTF_8)
                                .length;
        String exact = prefix + "x".repeat(pad) + suffix;
        for (String mode : List.of("json", "gzip")) {
            Settings s = new Settings("cap-at-" + mode);
            s.bytes = 1024;
            program(
                    s.name,
                    List.of(
                            grant(DwollaPeer.TOKEN, 3600),
                            page("customers", 0L, null, 25, exact).put("mode", mode)));
            success(run(s));
            consumed(s.name, 2);
            assertRows(s.name, List.of(expected("customers", null, exact)));
            Settings over = new Settings("cap-over-" + mode);
            over.bytes = 1024;
            over.retries = 3;
            bad(
                    over,
                    List.of(
                            page("customers", 0L, null, 25, prefix + "x".repeat(pad + 1) + suffix)
                                    .put("mode", mode)),
                    "max_response_bytes");
        }
        for (boolean chunked : List.of(false, true)) {
            Settings s = new Settings("wire-stored-" + chunked);
            s.bytes = 1024;
            s.retries = 3;
            bad(
                    s,
                    List.of(
                            page("customers", 0L, null, 25, exact)
                                    .put("mode", "stored_gzip")
                                    .put("chunked", chunked)),
                    "wire response exceeds max_response_bytes");
        }
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings s = new Settings(mode);
            s.retries = 3;
            bad(
                    s,
                    List.of(
                            page("customers", 0L, null, 25, entity(C1, FIRST, EXTRA))
                                    .put("mode", mode)),
                    "Dwolla");
        }
    }

    @Test
    void rejectsWrongMediaUtf8DuplicateJsonKeysAndExcessiveParsingWork() throws Exception {
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1")) {
            Settings s = new Settings("mime-" + mime.length());
            bad(s, List.of(page("customers", 0L, null, 25).put("mime", mime)), "Dwolla");
        }
        bad(
                new Settings("utf8"),
                List.of(
                        page("customers", 0L, null, 25)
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
                "Dwolla");
        for (String raw : List.of("{\"total\":0,\"total\":1}", "{\"total\":0} []"))
            bad(
                    new Settings("json-broken-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(page("customers", 0L, null, 25).put("response", raw)),
                    "Dwolla");
        String extra = ",\"extra\":" + "[".repeat(95) + "0" + "]".repeat(95);
        bad(
                new Settings("json-depth"),
                List.of(page("customers", 0L, null, 25, entity(C1, FIRST, extra))),
                "Dwolla");
    }

    @Test
    void rejectsInvalidOptionsBeforeEvenAcquiringATokenAndCompletesEmptyDatedWindowsWithoutNetwork()
            throws Exception {
        for (String key :
                List.of(
                        "page_size",
                        "max_pages_per_resource",
                        "max_customer_partitions",
                        "max_rows_per_response",
                        "max_response_bytes",
                        "connect_timeout_ms",
                        "request_timeout_ms",
                        "operation_timeout_ms")) {
            Settings s = new Settings("bad-option-" + key);
            s.override = key;
            s.overrideValue = 0;
            fails(s, List.of(), key);
        }
        Settings environment = new Settings("bad-environment");
        environment.environment = "untrusted";
        fails(environment, List.of(), "environment");
        Settings start = new Settings("bad-start");
        start.start = "2024-02-30T00:00:00Z";
        fails(start, List.of(), "start_date");
        Settings equal = new Settings("empty-customers");
        equal.end = FIRST;
        program(equal.name, List.of());
        success(run(equal));
        consumed(equal.name, 0);
        assertRows(equal.name, List.of());
    }

    @Test
    void keepsTlsVerificationAndCancelsDuringGrantOrDataWithoutFurtherRequests() throws Exception {
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings host = new Settings("wrong-name");
        host.trust = wrongNameTrust;
        fails(host, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
        for (boolean authenticating : List.of(false, true)) {
            Settings s = new Settings("cancel-" + authenticating);
            List<ObjectNode> steps = new ArrayList<>();
            if (!authenticating) steps.add(grant(DwollaPeer.TOKEN, 3600));
            steps.add(
                    authenticating
                            ? grant(DwollaPeer.TOKEN, 3600).put("mode", "trickle")
                            : page("customers", 0L, null, 25).put("mode", "trickle"));
            program(s.name, steps);
            String id = jobId();
            Future<Container.ExecResult> running = tasks.submit(() -> s.runJob(engine, id, false));
            try {
                Awaitility.await()
                        .atMost(30, TimeUnit.SECONDS)
                        .until(() -> engine.exists(s.name + ".started"));
                success(engine.cancelJob(id));
                Awaitility.await()
                        .atMost(10, TimeUnit.SECONDS)
                        .until(() -> engine.exists(s.name + ".disconnect"));
                running.get(30, TimeUnit.SECONDS);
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
    void restoresACommittedHalOffsetWithAFreshGrantAndWithoutReplayingThePreviousPage()
            throws Exception {
        Settings s = new Settings("offset-savepoint");
        String a = entity(C1, FIRST, EXTRA), b = entity(C2, FIRST, EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                grant(DwollaPeer.TOKEN, 3600),
                                page("customers", 0L, 25L, 25, a),
                                page("customers", 25L, null, 25, b).put("mode", "partial")));
        assertRows(s.name, List.of(expected("customers", null, a)));
        program(
                "offset-restored",
                List.of(grant(DwollaPeer.TOKEN, 3600), page("customers", 25L, null, 25, b)));
        success(s.runJob(engine, id, true));
        consumed("offset-restored", 2);
        assertRows(s.name, List.of(expected("customers", null, a), expected("customers", null, b)));
    }

    @Test
    void restoresAFundingOffsetOnlyAfterRevalidatingItsUnfilteredCustomer() throws Exception {
        Settings s = new Settings("child-offset-savepoint");
        s.resources = "funding_sources";
        String parent = entity(C1, "2010-01-01T00:00:00Z", EXTRA);
        String a = entity("fund-one", FIRST, EXTRA), b = entity("fund-two", FIRST, EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                grant(DwollaPeer.TOKEN, 3600),
                                page("customers", 0L, null, 25, parent),
                                funding(C1, null, 25L, 25, a),
                                funding(C1, 25L, null, 25, b).put("mode", "partial")));
        assertRows(s.name, List.of(expected("funding_sources", C1, a)));
        program(
                "child-offset-restored",
                List.of(
                        grant(DwollaPeer.TOKEN, 3600),
                        page("customers", 0L, null, 25, parent),
                        funding(C1, 25L, null, 25, b)));
        success(s.runJob(engine, id, true));
        consumed("child-offset-restored", 3);
        assertRows(
                s.name,
                List.of(expected("funding_sources", C1, a), expected("funding_sources", C1, b)));
    }

    @Test
    void restoresOrRejectsUnfilteredCustomerParentsBeforeContinuingFundingChildren()
            throws Exception {
        for (boolean changed : List.of(false, true)) {
            Settings s = new Settings("parent-savepoint-" + changed);
            s.resources = "funding_sources";
            String p1 = entity(C1, "2010-01-01T00:00:00Z", EXTRA),
                    p2 = entity(C2, "2010-01-01T00:00:00Z", EXTRA),
                    a = entity("fund-one", FIRST, EXTRA),
                    b = entity("fund-two", FIRST, EXTRA);
            String id =
                    saveBlocked(
                            s,
                            List.of(
                                    grant(DwollaPeer.TOKEN, 3600),
                                    page("customers", 0L, null, 25, p1, p2),
                                    funding(C1, null, null, 25, a),
                                    funding(C2, null, null, 25, b).put("mode", "partial")));
            assertRows(s.name, List.of(expected("funding_sources", C1, a)));
            List<ObjectNode> steps = new ArrayList<>();
            steps.add(grant(DwollaPeer.TOKEN, 3600));
            steps.add(
                    page(
                            "customers",
                            0L,
                            null,
                            25,
                            p1,
                            changed ? p2.replace("数据", "changed") : p2));
            if (!changed) steps.add(funding(C2, null, null, 25, b));
            program("parent-restored-" + changed, steps);
            Container.ExecResult result = s.runJob(engine, id, true);
            if (changed) {
                String output = result.getStdout() + result.getStderr();
                assertNotEquals(0, result.getExitCode(), output);
                assertTrue(output.contains("checkpoint parent page changed before replay"), output);
            } else success(result);
            consumed("parent-restored-" + changed, changed ? 2 : 3);
            assertRows(
                    s.name,
                    changed
                            ? List.of(expected("funding_sources", C1, a))
                            : List.of(
                                    expected("funding_sources", C1, a),
                                    expected("funding_sources", C2, b)));
        }
    }

    @Test
    void restoresATerminalSavepointWithoutAnyAuthenticatedRequestOrDuplicateRows()
            throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/dwolla-terminal.conf";
        String row = entity(C1, FIRST, EXTRA);
        program(
                s.name,
                List.of(grant(DwollaPeer.TOKEN, 3600), page("customers", 0L, null, 25, row)));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.runJob(engine, id, false));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> assertRows(s.name, List.of(expected("customers", null, row))));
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
        Future<Container.ExecResult> resumed = tasks.submit(() -> s.runJob(engine, id, true));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-restored", 0);
            assertRows(s.name, List.of(expected("customers", null, row)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void verifiesPartialCustomerReplayFrozenWindowCredentialScopeAndZeroWorkWithPackagedReaders()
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
                first.add(entity(uuid(i), FIRST, ",\"marker\":\"synthetic-response-record\""));
            boolean filtered = mode.equals("filtered-change") || mode.equals("frozen");
            if (filtered)
                first.add(entity(uuid(34), "2100-01-01T00:00:00Z", ",\"marker\":\"outside\""));
            List<String> second = new ArrayList<>(first);
            if (mode.equals("changed-prefix"))
                second.set(0, second.get(0).replace("synthetic-response-record", "changed"));
            if (mode.equals("changed-suffix"))
                second.set(32, second.get(32).replace("synthetic-response-record", "changed"));
            if (mode.equals("filtered-change"))
                second.set(33, second.get(33).replace("outside", "changed"));
            if (mode.equals("reordered-object"))
                for (int i = 1; i <= 33; i++)
                    second.set(
                            i - 1,
                            "{\"marker\":\"synthetic-response-record\",\"created\":\"2024-02-29T00:00:00Z\",\"id\":\""
                                    + uuid(i)
                                    + "\"}");
            List<ObjectNode> steps =
                    new ArrayList<>(
                            List.of(
                                    grant(DwollaPeer.TOKEN, 3600),
                                    page("customers", 0L, 50L, 50, first.toArray(new String[0])),
                                    grant(DwollaPeer.TOKEN, 3600),
                                    page("customers", 0L, 50L, 50, second.toArray(new String[0]))));
            boolean rejected = mode.startsWith("changed-") || mode.equals("filtered-change");
            if (!rejected) steps.add(page("customers", 50L, null, 50));
            program("probe-" + mode, steps);
            success(engine.probe(mode));
            consumed("probe-" + mode, rejected ? 4 : 5);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String uuid(int id) {
        return String.format(Locale.ROOT, "00000000-0000-4000-8000-%012d", id);
    }

    private static String entity(String id, String created, String extra) {
        return "{\"id\":"
                + JSON.getNodeFactory().textNode(id)
                + (created == null ? "" : ",\"created\":" + JSON.getNodeFactory().textNode(created))
                + extra
                + "}";
    }

    private static JsonNode expected(String resource, String customer, String raw)
            throws IOException {
        JsonNode value = JSON.readTree(raw);
        ObjectNode result =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("id", value.path("id").textValue());
        if (customer == null) result.putNull("customer_id");
        else result.put("customer_id", customer);
        if (resource.equals("business-classifications")) result.putNull("created_at");
        else
            result.put(
                    "created_at",
                    OffsetDateTime.parse(value.path("created").textValue()).toInstant().toString());
        result.set("record", value);
        return result;
    }

    private static ObjectNode grant(String token, int seconds) {
        return JSON.createObjectNode()
                .put("host", DwollaPeer.HOST)
                .put("path", "/token")
                .put("method", "POST")
                .put("grant", true)
                .put(
                        "response",
                        "{\"access_token\":"
                                + JSON.getNodeFactory().textNode(token)
                                + ",\"token_type\":\"bearer\",\"expires_in\":"
                                + seconds
                                + "}");
    }

    private static ObjectNode page(
            String resource, Long offset, Long next, int limit, String... rows) {
        return hal(resource, "/" + resource.replace('_', '-'), offset, next, limit, rows);
    }

    private static ObjectNode funding(
            String customer, Long offset, Long next, int limit, String... rows) {
        return hal(
                "funding_sources",
                "/customers/" + customer + "/funding-sources",
                offset,
                next,
                limit,
                rows);
    }

    private static ObjectNode hal(
            String resource, String path, Long offset, Long next, int limit, String... rows) {
        ObjectNode root = JSON.createObjectNode();
        ArrayNode records = root.putObject("_embedded").putArray(resource.replace('_', '-'));
        for (String row : rows) {
            try {
                records.add(JSON.readTree(row));
            } catch (IOException invalid) {
                throw new IllegalArgumentException("Invalid independent fixture JSON", invalid);
            }
        }
        if (next != null)
            root.putObject("_links")
                    .putObject("next")
                    .put(
                            "href",
                            "https://"
                                    + DwollaPeer.HOST
                                    + path
                                    + "?limit="
                                    + limit
                                    + "&offset="
                                    + next);
        ObjectNode step =
                JSON.createObjectNode()
                        .put("host", DwollaPeer.HOST)
                        .put("path", path)
                        .put("mime", "application/vnd.dwolla.v1.hal+json; charset=utf-8")
                        .put("response", root.toString());
        if (offset != null)
            step.putObject("query")
                    .put("limit", Integer.toString(limit))
                    .put("offset", Long.toString(offset));
        return step;
    }

    private void bad(Settings s, List<ObjectNode> data, String reason) throws Exception {
        List<ObjectNode> steps = new ArrayList<>();
        steps.add(grant(DwollaPeer.TOKEN, 3600));
        steps.addAll(data);
        fails(s, steps, reason);
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.runJob(engine, id, false));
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
        return settings.runJob(engine, jobId(), false);
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(DwollaPeer.SECRET), "client secret leaked");
        assertFalse(output.contains(DwollaPeer.ACCESS_KEY), "access key leaked");
        assertFalse(output.contains(DwollaPeer.TOKEN), "bearer token leaked");
        assertFalse(output.contains(DwollaPeer.SECOND_TOKEN), "renewed bearer token leaked");
        assertFalse(
                output.contains(
                        Base64.getEncoder()
                                .encodeToString(
                                        (DwollaPeer.ACCESS_KEY + ":" + DwollaPeer.SECRET)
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
                                DwollaPeer.PASSWORD,
                                "-keypass",
                                DwollaPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DwollaPeer.PASSWORD.toCharArray());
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
     * Supplies one credential-bound source object without shell interpolation.
     *
     * <p>Both API hosts resolve to owned TLS fixtures and secret values are synthetic.
     */
    private static final class Settings {
        final String name;
        String trust = DwollaIT.trust,
                config = "/dwolla.conf",
                resources = "customers",
                start = FIRST,
                end = LAST,
                environment = "production",
                override;
        Object overrideValue;
        int page = 25,
                pages = 10000,
                parents = 100000,
                maxRows = 20000,
                bytes = 16777216,
                connect = 10000,
                timeout = 30000,
                operation = 120000,
                retries = 0,
                retryDelay = 60000;

        Settings(String name) {
            this.name = name;
        }

        private Container.ExecResult runJob(Engine engine, String id, boolean restore)
                throws Exception {
            // The container discovers plugins before the CLI applies job variables.
            Path template = ContainerUtil.getResourcesFile(config).toPath();
            String document = Files.readString(template);
            String marker = "Dwolla {}";
            if (!document.contains(marker)) {
                throw new IOException("Missing Dwolla source in " + config);
            }
            Path job = Files.createTempFile(template.getParent(), "dwolla-job-", ".conf");
            try {
                Files.writeString(job, document.replace(marker, "Dwolla " + source()));
                String resource = "/" + job.getFileName();
                String[] variables = {
                    "api.output=" + name,
                    "api.access_key=" + DwollaPeer.ACCESS_KEY,
                    "api.secret_key=" + DwollaPeer.SECRET
                };
                return restore
                        ? engine.restoreJob(resource, id, variables)
                        : engine.executeJob(resource, id, variables);
            } finally {
                Files.deleteIfExists(job);
            }
        }

        private ObjectNode source() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("parallelism", 1)
                            .put("plugin_output", "dwolla_rows")
                            .put("access_key", "${api.access_key}")
                            .put("secret_key", "${api.secret_key}")
                            .put("environment", environment)
                            .put("tls_trust_certificate", trust)
                            .put("page_size", page)
                            .put("max_pages_per_resource", pages)
                            .put("max_customer_partitions", parents)
                            .put("max_rows_per_response", maxRows)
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
        private static final String PEER = "/tmp/dwolla-peer";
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
            container.withExtraHost(DwollaPeer.HOST, "127.0.0.1");
            container.withExtraHost(DwollaPeer.SANDBOX_HOST, "127.0.0.1");
            container.withExtraHost("dwolla-trap.invalid", "127.0.0.1");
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
                stage(container, DwollaPeer.class);
                stage(container, DwollaRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Dwolla fixture", failure);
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
                    DwollaPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/dwolla.conf",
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
                    DwollaRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/dwolla-" + name;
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
