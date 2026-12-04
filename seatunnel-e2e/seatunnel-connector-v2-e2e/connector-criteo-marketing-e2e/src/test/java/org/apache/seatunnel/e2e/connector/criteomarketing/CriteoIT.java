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
package org.apache.seatunnel.e2e.connector.criteomarketing;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoRecoveryProbe;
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
import java.time.LocalDate;
import java.time.ZoneOffset;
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
 * Executes Criteo Marketing source jobs using a packaged Zeta engine and a separate HTTPS peer.
 *
 * <p>An independent Criteo HTTPS peer verifies native requests and exact committed rows.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CriteoIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static final LocalDate DAY = LocalDate.now(ZoneOffset.UTC).minusDays(14);
    private static final String TOKEN_PATH = "/oauth2/token";
    private static final String ADSET_PATH = "/2026-07/marketing-solutions/ad-sets/search";
    private static final String REPORT_PATH = "/2026-07/statistics/report";
    private static String trust, wrongTrust, wrongNameTrust;
    @TempDir static Path directory;
    private final ExecutorService tasks = Executors.newCachedThreadPool();
    private Engine engine;
    private Future<Container.ExecResult> peer;
    private String active;

    @BeforeAll
    void startsOnlyOwnedTlsAndEngineServices() throws Exception {
        trust = identity("trusted", CriteoPeer.HOST);
        wrongTrust = identity("untrusted", CriteoPeer.HOST);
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
    void readsBothNativeResourcesAndPreservesEveryReportDimensionAndRawValue() throws Exception {
        Settings s = new Settings("both-resources");
        s.last = DAY.plusDays(6);
        s.parallel = 3;
        String first = spend(DAY, "100", "1001", "\"0.000000000000000001\"");
        String tie = spend(DAY, "100", "1002", "-12345678901234567890.123456789012345678");
        String boundary = spend(DAY.plusDays(3), "100", "1001", "null");
        String last = spend(DAY.plusDays(6), "100", "1001", "0");
        String nativeAdset =
                "{\"id\":\"1001\",\"type\":\"ReadAdSetV26Q1\",\"attributes\":"
                        + "{\"advertiserId\":\"100\",\"name\":\"活动🌍\",\"budget\":{\"budgetAmount\":"
                        + "123456789012345678.12345678},\"unknownFutureField\":[null,true]}}";
        ObjectNode firstWindow = report(s, DAY, DAY.plusDays(3), first, tie, boundary);
        firstWindow.put("mime", "application/octet-stream");
        ok(
                s,
                List.of(
                        token("old"),
                        firstWindow,
                        report(s, DAY.plusDays(4), DAY.plusDays(6), last),
                        adsets(s, nativeAdset)),
                expectedSpend(first, DAY, "100", "1001"),
                expectedSpend(tie, DAY, "100", "1002"),
                expectedSpend(boundary, DAY.plusDays(3), "100", "1001"),
                expectedSpend(last, DAY.plusDays(6), "100", "1001"),
                expected("adsets", "1001", null, nativeAdset));
    }

    @Test
    void readsFilteredAdSetsWithoutReportDatesAndPreservesHiddenFields() throws Exception {
        Settings s = Settings.adsets("adset-filters");
        s.advertisers = List.of("100", "200");
        s.adsets = List.of("1001");
        String item = adset("1001", "100", "精确,\"字段\nline");
        ObjectNode response = adsets(s, item);
        ObjectNode body = (ObjectNode) JSON.readTree(response.path("response").asText());
        body.putArray("warnings").addObject().put("code", "synthetic-warning");
        response.put("response", body.toString()).put("mime", "application/vnd.api+json");
        ok(s, List.of(token("old"), response), expected("adsets", "1001", null, item));
    }

    @Test
    void treatsOnlyValidEmptyArraysAsZeroRows() throws Exception {
        Settings s = new Settings("empty");
        ok(s, List.of(token("old"), report(s, DAY, DAY), adsets(s)));
        Settings missing = Settings.adsets("missing-data");
        fails(
                missing,
                List.of(token("old"), adsets(missing).put("response", "{}")),
                "expected array");
        Settings nulls = Settings.adsets("null-data");
        fails(
                nulls,
                List.of(token("old"), adsets(nulls).put("response", "{\"data\":null}")),
                "expected array");
    }

    @Test
    void narrowsSaturatedWindowsBeforeEmittingAndKeepsBothInclusiveEdges() throws Exception {
        Settings s = new Settings("narrow-spend");
        s.resources = List.of("ad_spend_daily");
        s.first = DAY;
        s.last = DAY.plusDays(3);
        s.rowLimit = 2;
        s.advertisers = List.of("100");
        s.adsets = List.of("1001", "1002");
        String early = spend(DAY, "100", "1001", "\"1.25\"");
        String late = spend(s.last, "100", "1002", "\"2.50\"");
        String discarded = spend(DAY, "100", "1002", "9999");
        ok(
                s,
                List.of(
                        token("old"),
                        report(s, DAY, s.last, early, late),
                        report(s, DAY, DAY.plusDays(1), early, discarded),
                        report(s, DAY, DAY, early),
                        report(s, DAY.plusDays(1), s.last, late)),
                expectedSpend(early, DAY, "100", "1001"),
                expectedSpend(late, s.last, "100", "1002"));
    }

    @Test
    void rejectsSaturatedSingletonsAndOversizedAdSetResponsesWithoutPublishing() throws Exception {
        Settings report = new Settings("singleton-cap");
        report.resources = List.of("ad_spend_daily");
        report.rowLimit = 2;
        fails(
                report,
                List.of(
                        token("old"),
                        report(
                                report,
                                DAY,
                                DAY,
                                spend(DAY, "100", "1001", "1"),
                                spend(DAY, "100", "1002", "2"))),
                "daily report reached max_rows_per_response");
        assertRows(report.name, List.of());
        Settings adset = Settings.adsets("adset-cap");
        adset.rowLimit = 1;
        fails(
                adset,
                List.of(
                        token("old"),
                        adsets(adset, adset("11", "100", "one"), adset("12", "100", "two"))),
                "adsets exceeds max_rows_per_response");
        assertRows(adset.name, List.of());
    }

    @Test
    void normalizesSlashDatesAndKeepsDocumentedUnknownDimensionMarkers() throws Exception {
        Settings s = new Settings("report-day");
        s.resources = List.of("ad_spend_daily");
        String slash = DAY.getYear() + "/" + DAY.getMonthValue() + "/" + DAY.getDayOfMonth();
        String item =
                "{\"Day\":\""
                        + slash
                        + "\",\"AdvertiserId\":100,\"CampaignId\":\"-1\",\"AdsetId\":null,\"AdvertiserCost\":\"-0.001\"}";
        ok(
                s,
                List.of(token("old"), report(s, DAY, DAY, item)),
                expected("ad_spend_daily", "[\"100\",\"-1\",null,\"" + DAY + "\"]", DAY, item));
    }

    @Test
    void rejectsOutOfWindowAndMalformedReportRowsBeforePublishingTheirPrefix() throws Exception {
        Settings outside = new Settings("out-of-window");
        outside.resources = List.of("ad_spend_daily");
        String valid = spend(DAY, "100", "1001", "1");
        fails(
                outside,
                List.of(
                        token("old"),
                        report(
                                outside,
                                DAY,
                                DAY,
                                valid,
                                spend(DAY.plusDays(1), "100", "1001", "2"))),
                "outside the requested window");
        assertRows(outside.name, List.of());
        Settings invalid = new Settings("invalid-date");
        invalid.resources = List.of("ad_spend_daily");
        fails(
                invalid,
                List.of(
                        token("old"),
                        report(
                                invalid,
                                DAY,
                                DAY,
                                valid,
                                valid.replace(DAY.toString(), "2026/2/30"))),
                "invalid report Day");
        assertRows(invalid.name, List.of());
    }

    @Test
    void rejectsAdSetRowsOutsideTheAdvertiserAndAdSetFilters() throws Exception {
        Settings s = Settings.adsets("wrong-scope-row");
        s.advertisers = List.of("110");
        s.adsets = List.of("1001");
        fails(
                s,
                List.of(token("old"), adsets(s, adset("1001", "111", "different advertiser"))),
                "advertiser differs from advertiser_ids");
        assertRows(s.name, List.of());
    }

    @Test
    void failsOnProviderErrorsEvenWhenTheEnvelopeAlsoContainsData() throws Exception {
        Settings s = Settings.adsets("http200-errors");
        ObjectNode step = adsets(s, adset("1001", "100", "would-be partial"));
        ObjectNode body = (ObjectNode) JSON.readTree(step.path("response").asText());
        body.putArray("errors").addObject().put("detail", "private-provider-message");
        fails(
                s,
                List.of(token("old"), step.put("response", body.toString())),
                "provider reported errors");
        assertRows(s.name, List.of());
    }

    @Test
    void renewsExactlyOnceWhenAReadReturnsUnauthorized() throws Exception {
        Settings s = Settings.adsets("renew401");
        String item = adset("1", "100", "renewed");
        ok(
                s,
                List.of(
                        token("old"),
                        adsets(s).put("status", 401),
                        token("new"),
                        adsets(s, item).put("auth", "new")),
                expected("adsets", "1", null, item));
        Settings twice = Settings.adsets("renew401-twice");
        fails(
                twice,
                List.of(
                        token("old"),
                        adsets(twice).put("status", 401),
                        token("new"),
                        adsets(twice).put("auth", "new").put("status", 401)),
                "HTTP 401");
    }

    @Test
    void renewsExpiredTokensBeforeTheNextResource() throws Exception {
        Settings s = new Settings("expires");
        ok(
                s,
                List.of(
                        grant("old", 1, false),
                        report(s, DAY, DAY).put("delay", 1300),
                        token("new"),
                        adsets(s).put("auth", "new")));
    }

    @Test
    void retriesAnExplicitlyThrottledGrantAndDoesNotReplayAnAmbiguousGrant() throws Exception {
        Settings throttle = Settings.adsets("grant-429");
        throttle.retries = 2;
        ok(
                throttle,
                List.of(
                        token("old").put("status", 429).put("Retry-After", "1"),
                        token("old"),
                        adsets(throttle)));
        delayAtLeast(throttle.name, 0, 1, 1000);
        Settings ambiguous = Settings.adsets("grant-503");
        ambiguous.retries = 2;
        fails(
                ambiguous,
                List.of(
                        token("old")
                                .put("status", 503)
                                .put("response", "{\"description\":\"private-provider-message\"}")),
                "HTTP 503");
    }

    @Test
    void honorsTheLongerEpochThrottleAndRetriesReadOnlyPostAfterServiceFailure() throws Exception {
        Settings s = Settings.adsets("rate-and-service");
        s.retries = 2;
        String row = adset("1001", "100", "transient success");
        ok(
                s,
                List.of(
                        token("old"),
                        adsets(s).put("status", 429).put("Retry-After", "1").put("resetSeconds", 2),
                        adsets(s).put("status", 503),
                        adsets(s, row)),
                expected("adsets", "1001", null, row));
        delayAtLeast(s.name, 1, 2, 1950);
        delayAtLeast(s.name, 2, 3, 500);
    }

    @Test
    void rejectsRevokedScopeRetiredVersionAndExcessiveThrottleInsteadOfReturningEmpty()
            throws Exception {
        Settings denied = Settings.adsets("denied");
        denied.retries = 2;
        fails(denied, List.of(token("old"), adsets(denied).put("status", 403)), "HTTP 403");
        Settings retired = Settings.adsets("retired");
        retired.retries = 2;
        fails(retired, List.of(token("old"), adsets(retired).put("status", 410)), "HTTP 410");
        Settings budget = Settings.adsets("retry-budget");
        budget.retries = 2;
        budget.retryDelay = 2000;
        fails(
                budget,
                List.of(
                        token("old"),
                        adsets(budget).put("status", 429).put("Retry-After", "99999999999")),
                "max_retry_delay_ms");
    }

    @Test
    void rejectsInvalidTokenSchemasAndDoesNotStartADataRequest() throws Exception {
        Settings s = Settings.adsets("token-shape");
        fails(
                s,
                List.of(
                        token("old")
                                .put(
                                        "response",
                                        "{\"access_token\":\"invalid header value\",\"token_type\":\"bearer\",\"expires_in\":0}")),
                "invalid OAuth token response");
    }

    @Test
    void validatesGzipUtf8TrailingTokensAndDuplicateJsonFields() throws Exception {
        Settings compressed = Settings.adsets("gzip");
        String item = adset("1001", "100", "配送🌍");
        ok(
                compressed,
                List.of(token("old"), adsets(compressed, item).put("mode", "gzip")),
                expected("adsets", "1001", null, item));
        Settings utf = Settings.adsets("invalid-utf8");
        fails(
                utf,
                List.of(
                        token("old"),
                        adsets(utf)
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "invalid UTF-8");
        Settings duplicate = Settings.adsets("duplicate-json");
        fails(
                duplicate,
                List.of(
                        token("old"),
                        adsets(duplicate).put("response", "{\"data\":[],\"data\":[]}")),
                "invalid JSON");
        Settings trailing = Settings.adsets("trailing-json");
        fails(
                trailing,
                List.of(token("old"), adsets(trailing).put("response", "{\"data\":[]}{}")),
                "invalid JSON");
    }

    @Test
    void boundsWireAndDecompressedResponsesAndRejectsMismatchedMedia() throws Exception {
        Settings decoded = Settings.adsets("decoded-size");
        decoded.bytes = 384;
        String oversized = adset("1001", "100", "押".repeat(1000));
        fails(
                decoded,
                List.of(token("old"), adsets(decoded, oversized).put("mode", "gzip")),
                "decoded response exceeds max_response_bytes");
        Settings wire = Settings.adsets("wire-size");
        wire.bytes = 384;
        fails(
                wire,
                List.of(token("old"), adsets(wire, oversized)),
                "wire response exceeds max_response_bytes");
        Settings html = Settings.adsets("unexpected-media");
        fails(
                html,
                List.of(token("old"), adsets(html).put("mime", "text/html")),
                "unexpected HTTPS response media type");
    }

    @Test
    void keepsCertificateAndHostnameVerificationAndRefusesRedirects() throws Exception {
        Settings wrongCa = Settings.adsets("tls-wrong-ca");
        wrongCa.certificate = wrongTrust;
        fails(wrongCa, List.of(), "certificate");
        selectIdentity("wrong-name");
        Settings wrongName = Settings.adsets("tls-wrong-name");
        wrongName.certificate = wrongNameTrust;
        fails(wrongName, List.of(), "certificate");
        selectIdentity("trusted");
        Settings moved = Settings.adsets("redirect");
        fails(
                moved,
                List.of(token("old"), adsets(moved).put("mode", "redirect").put("status", 302)),
                "HTTP 302");
    }

    @Test
    void boundsATricklingBodyByElapsedOperationTimeAndCancelsStalledReads() throws Exception {
        Settings trickle = Settings.adsets("trickle");
        trickle.request = 1400;
        trickle.operation = 1500;
        fails(trickle, List.of(token("old"), adsets(trickle).put("mode", "trickle")), "HTTPS");
        Awaitility.await()
                .atMost(15, TimeUnit.SECONDS)
                .until(() -> engine.exists(trickle.name + ".disconnect"));
        assertRows(trickle.name, List.of());

        Settings stalled = Settings.adsets("cancel");
        stalled.request = 30000;
        stalled.operation = 35000;
        program(stalled.name, List.of(token("old"), adsets(stalled).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> result =
                tasks.submit(() -> engine.executeSettings(stalled, id, false));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(stalled.name + ".started"));
            success(engine.cancelJob(id));
            result.get(20, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(15, TimeUnit.SECONDS)
                    .until(() -> engine.exists(stalled.name + ".disconnect"));
        } finally {
            if (!result.isDone()) {
                engine.cancelJob(id);
                result.cancel(true);
            }
        }
        consumed(stalled.name, 2);
        assertRows(stalled.name, List.of());
    }

    @Test
    void restoresTheNextReportWindowUnderTheSameAppWithRotatedClientSecret() throws Exception {
        Settings s = new Settings("restore-window");
        s.resources = List.of("ad_spend_daily");
        s.last = DAY.plusDays(4);
        String prior = spend(DAY, "100", "1001", "1");
        String suffix = spend(s.last, "100", "1002", "2");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                token("old"),
                                report(s, DAY, DAY.plusDays(3), prior),
                                report(s, s.last, s.last, suffix).put("mode", "partial")));
        s.secret = CriteoPeer.ROTATED_SECRET;
        String phase = s.name + "-restored";
        program(phase, List.of(grant("old", 900, true), report(s, s.last, s.last, suffix)));
        success(engine.executeSettings(s, id, true));
        consumed(phase, 2);
        assertRows(
                s.name,
                List.of(
                        expectedSpend(prior, DAY, "100", "1001"),
                        expectedSpend(suffix, s.last, "100", "1002")));
    }

    @Test
    void restoresAnInterruptedAdSetBodyWithoutRereadingPreviouslyAcceptedReportRows()
            throws Exception {
        Settings s = new Settings("restore-resource");
        String prior = spend(DAY, "100", "1001", "9");
        String suffix = adset("1002", "100", "after-report");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                token("old"),
                                report(s, DAY, DAY, prior),
                                adsets(s, suffix).put("mode", "partial")));
        String phase = s.name + "-restored";
        program(phase, List.of(token("old"), adsets(s, suffix)));
        success(engine.executeSettings(s, id, true));
        consumed(phase, 2);
        assertRows(
                s.name,
                List.of(
                        expectedSpend(prior, DAY, "100", "1001"),
                        expected("adsets", "1002", null, suffix)));
    }

    @Test
    void rejectsChangedReportScopeOnActualSavepointRestoreBeforeAnyRequest() throws Exception {
        Settings s = new Settings("restore-scope");
        s.resources = List.of("ad_spend_daily");
        String id =
                saveBlocked(s, List.of(token("old"), report(s, DAY, DAY).put("mode", "partial")));
        s.currency = "EUR";
        String phase = s.name + "-changed";
        program(phase, List.of());
        Container.ExecResult result = engine.executeSettings(s, id, true);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(
                output.contains("checkpoint credentials, filters, or resource scope changed"),
                output);
        consumed(phase, 0);
        assertRows(s.name, List.of());
    }

    @Test
    void restoresACompletedSourceWithoutAuthOrDuplicateRows() throws Exception {
        Settings s = new Settings("terminal");
        s.file = "/criteo-terminal.conf";
        String item = adset("1001", "100", "completed");
        List<JsonNode> wanted = List.of(expected("adsets", "1001", null, item));
        program(s.name, List.of(token("old"), report(s, DAY, DAY), adsets(s, item)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeSettings(s, id, false));
        try {
            Awaitility.await()
                    .atMost(40, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(s.name, wanted));
            long before = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > before);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, 3);
        long original = engine.completedAcrossPipelines(id);
        String phase = s.name + "-restored";
        program(phase, List.of());
        Future<Container.ExecResult> restored =
                tasks.submit(() -> engine.executeSettings(s, id, true));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    engine.completedAcrossPipelines(id) > original
                                            || restored.isDone());
            consumed(phase, 0);
            assertRows(s.name, wanted);
        } finally {
            if (!restored.isDone()) {
                success(engine.cancelJob(id));
            }
            restored.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void verifiesPackagedReaderCheckpointOffsetsChangedDataAndZeroTraffic() throws Exception {
        for (String mode : List.of("resume", "changed-prefix", "changed-suffix")) {
            Settings s = Settings.adsets("probe-" + mode);
            String[] rows = new String[33];
            for (int i = 0; i < rows.length; ++i) {
                rows[i] = adset(Integer.toString(i + 1), "100", "record-" + (i + 1));
            }
            String[] changed = rows.clone();
            if (mode.equals("changed-prefix")) changed[0] = adset("1", "100", "changed");
            if (mode.equals("changed-suffix")) changed[32] = adset("33", "100", "changed");
            program(
                    s.name,
                    List.of(token("old"), adsets(s, rows), token("old"), adsets(s, changed)));
            success(engine.probe(mode));
            consumed(s.name, 4);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private void ok(Settings settings, List<ObjectNode> steps, JsonNode... rows) throws Exception {
        program(settings.name, steps);
        success(run(settings));
        consumed(settings.name, steps.size());
        assertRows(settings.name, List.of(rows));
    }

    private static ObjectNode request(String path, String auth, JsonNode body, String response) {
        ObjectNode step =
                JSON.createObjectNode()
                        .put("path", path)
                        .put("auth", auth)
                        .put("response", response);
        if (body != null) step.set("body", body);
        return step;
    }

    private static ObjectNode token(String token) {
        return grant(token, 900, false);
    }

    private static ObjectNode grant(String token, int expires, boolean rotated) {
        String value = token.equals("new") ? CriteoPeer.NEW_ACCESS : CriteoPeer.OLD_ACCESS;
        String response =
                JSON.createObjectNode()
                        .put("access_token", value)
                        .put("token_type", "Bearer")
                        .put("expires_in", expires)
                        .toString();
        return request(TOKEN_PATH, rotated ? "grant-rotated" : "grant", null, response);
    }

    private static ObjectNode adsets(Settings s, String... records) {
        ObjectNode body = JSON.createObjectNode();
        ObjectNode filters = body.putObject("filters");
        if (!s.advertisers.isEmpty()) s.advertisers.forEach(filters.putArray("advertiserIds")::add);
        if (!s.adsets.isEmpty()) s.adsets.forEach(filters.putArray("adSetIds")::add);
        return request(ADSET_PATH, "old", body, "{\"data\":[" + String.join(",", records) + "]}");
    }

    private static ObjectNode report(
            Settings s, LocalDate from, LocalDate through, String... records) {
        ObjectNode body =
                JSON.createObjectNode()
                        .put("format", "json")
                        .put("timezone", "UTC")
                        .put("currency", s.currency)
                        .put("advertiserIds", String.join(",", s.advertisers))
                        .put("startDate", from + "T00:00:00Z")
                        .put("endDate", through + "T00:00:00Z");
        body.putArray("dimensions").add("Day").add("AdvertiserId").add("CampaignId").add("AdsetId");
        body.putArray("metrics").add("AdvertiserCost");
        if (!s.adsets.isEmpty()) s.adsets.forEach(body.putArray("adSetIds")::add);
        return request(
                REPORT_PATH,
                "old",
                body,
                "{\"Rows\":["
                        + String.join(",", records)
                        + "],\"Total\":{\"AdvertiserCost\":\"1.00\"}}");
    }

    private static String spend(LocalDate day, String advertiser, String adset, String literal) {
        return "{\"Day\":\""
                + day
                + "\",\"AdvertiserId\":\""
                + advertiser
                + "\",\"CampaignId\":\"701\",\"AdsetId\":\""
                + adset
                + "\",\"AdvertiserCost\":"
                + literal
                + "}";
    }

    private static String adset(String id, String advertiser, String name) {
        ObjectNode item = JSON.createObjectNode().put("id", id).put("type", "ReadAdSetV26Q1");
        item.putObject("attributes")
                .put("advertiserId", advertiser)
                .put("name", name)
                .putNull("endDate");
        return item.toString();
    }

    private static JsonNode expectedSpend(
            String raw, LocalDate day, String advertiser, String adset) throws Exception {
        String id =
                JSON.createArrayNode()
                        .add(advertiser)
                        .add("701")
                        .add(adset)
                        .add(day.toString())
                        .toString();
        return expected("ad_spend_daily", id, day, raw);
    }

    private static JsonNode expected(String resource, String id, LocalDate day, String raw)
            throws Exception {
        ObjectNode node =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("id", id)
                        .put("report_date", day == null ? null : day.toString());
        node.set("record", JSON.readTree(raw));
        return node;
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

    private void delayAtLeast(String name, int before, int after, long millis) throws Exception {
        List<String> times = engine.lines(name + ".times");
        assertTrue(
                Long.parseLong(times.get(after)) - Long.parseLong(times.get(before)) >= millis,
                times.toString());
    }

    private void assertRows(String name, List<JsonNode> expected) throws Exception {
        Map<JsonNode, Integer> actual = new HashMap<>(), wanted = new HashMap<>();
        for (String line : engine.rows(name)) {
            JsonNode parsed = JSON.readTree(line);
            assertTrue(parsed.isObject() && parsed.size() == 4 && parsed.has("report_date"), line);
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
        for (String secret :
                List.of(
                        CriteoPeer.SECRET,
                        CriteoPeer.OLD_ACCESS,
                        CriteoPeer.NEW_ACCESS,
                        CriteoPeer.ROTATED_SECRET,
                        CriteoPeer.CLIENT)) {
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
                                CriteoPeer.PASSWORD,
                                "-keypass",
                                CriteoPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CriteoPeer.PASSWORD.toCharArray());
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
     * Supplies synthetic OAuth credentials and independently expected request scope to a test job.
     */
    private static final class Settings {
        final String name;
        String file = "/criteo.conf";
        String secret = CriteoPeer.SECRET;
        String certificate = CriteoIT.trust;
        String currency = "USD";
        List<String> resources = List.of("ad_spend_daily", "adsets");
        List<String> advertisers = List.of();
        List<String> adsets = List.of();
        LocalDate first = DAY;
        LocalDate last = DAY;
        int window = 4;
        int rowLimit = 100000;
        int parallel = 1;
        int request = 5000;
        int operation = 15000;
        int interval;
        int retries;
        int retryDelay = 4000;
        int bytes = 16777216;

        Settings(String name) {
            this.name = name;
        }

        static Settings adsets(String name) {
            Settings settings = new Settings(name);
            settings.file = "/criteo-adsets.conf";
            settings.resources = List.of("adsets");
            return settings;
        }

        ObjectNode source() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("plugin_output", "marketing_rows")
                            .put("access_key", CriteoPeer.CLIENT)
                            .put("client_secret", secret)
                            .put("report_window_days", window)
                            .put("max_rows_per_response", rowLimit)
                            .put("tls_trust_certificate", certificate)
                            .put("connect_timeout_ms", 1000)
                            .put("request_timeout_ms", request)
                            .put("operation_timeout_ms", operation)
                            .put("request_interval_ms", interval)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", retryDelay)
                            .put("max_response_bytes", bytes);
            source.set("resources", JSON.valueToTree(resources));
            source.set("advertiser_ids", JSON.valueToTree(advertisers));
            source.set("adset_ids", JSON.valueToTree(adsets));
            if (!"/criteo-adsets.conf".equals(file)) {
                source.put("start_date", first.toString());
                source.put("end_date", last.toString());
                source.put("currency", currency);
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
        private static final String PEER = "/tmp/criteomarketing-peer";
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
            Path template = ContainerUtil.getResourcesFile(settings.file).toPath();
            String document = Files.readString(template);
            String sourceMarker = "CriteoMarketing { parallelism = 1 }";
            if (!document.contains(sourceMarker)) {
                throw new IOException("Missing CriteoMarketing source in the fixture template");
            }
            document = document.replace(sourceMarker, "CriteoMarketing " + settings.source());
            document = document.replace("parallelism = 1", "parallelism = " + settings.parallel);
            Path config = Files.createTempFile(template.getParent(), "criteo-job-", ".conf");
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
         * <p>The production API alias resolves to loopback only inside this test container.
         */
        @Override
        protected void executeExtraCommands(GenericContainer<?> container)
                throws IOException, InterruptedException {
            super.executeExtraCommands(container);
            container.withExtraHost(CriteoPeer.HOST, "127.0.0.1");
            container.withExtraHost("criteomarketing-trap.invalid", "127.0.0.1");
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
                stage(container, CriteoPeer.class);
                stage(container, CriteoRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Criteo Marketing fixture", failure);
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
                    CriteoPeer.class.getName(),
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
                    CriteoRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/criteomarketing-" + name;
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
