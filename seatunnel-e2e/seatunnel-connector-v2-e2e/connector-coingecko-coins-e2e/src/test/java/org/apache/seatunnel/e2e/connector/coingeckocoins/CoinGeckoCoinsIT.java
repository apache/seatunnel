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
package org.apache.seatunnel.e2e.connector.coingeckocoins;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsRecoveryProbe;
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
import java.time.format.DateTimeFormatter;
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
 * Verifies native CoinGeckoCoins reads through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>Independent fixtures cover Public, Demo and Pro hosts, whole-object chart records and bounded
 * daily snapshots with checkpoint-safe date advancement.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CoinGeckoCoinsIT extends TestSuiteBase {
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
                        "trusted", CoinGeckoCoinsPeer.HOST + ",dns:" + CoinGeckoCoinsPeer.PRO_HOST);
        wrongTrust = identity("untrusted", CoinGeckoCoinsPeer.HOST);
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

    private static final LocalDate DAY = LocalDate.now(ZoneOffset.UTC).minusDays(5);
    private static final String BASE = "/api/v3/coins/bitcoin/";
    private static final String EXTRA =
            ",\"extra\":{\"nullable\":null,\"unicode\":\"\u6570\u636e\",\"big\":9223372036854775808,\"decimal\":123456789012345678.12345678900}";

    @Test
    void exportsWholeNativeChartObjectsForEachPlanWithOnlyItsMatchingCredential() throws Exception {
        for (String plan : List.of("public", "demo", "pro")) {
            Settings s = new Settings("chart-" + plan, "market_chart");
            s.plan = plan;
            s.currency = "USD";
            String value = chart(EXTRA);
            program(s.name, List.of(chartGet(plan, "vs_currency=usd&days=30", value)));
            success(run(s));
            consumed(s.name, 1);
            assertRows(s.name, List.of(expected(null, "usd", value)));
        }
    }

    @Test
    void normalizesNumericSamplingAndCurrencyWithoutChangingNativeTuplePrecision()
            throws Exception {
        Settings s = new Settings("ordered-tuples", "market_chart");
        s.days = "0001";
        s.currency = "UsD";
        String value = chart(EXTRA);
        program(s.name, List.of(chartGet("public", "vs_currency=usd&days=1", value)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected(null, "usd", value)));
    }

    @Test
    void usesEachPlansFormalHistoricalDateWireAndNormalizesLegacyInput() throws Exception {
        for (String plan : List.of("public", "demo", "pro")) {
            Settings s = new Settings("history-" + plan, "history");
            s.plan = plan;
            s.start = legacy(DAY);
            s.end = legacy(DAY);
            String value = history(EXTRA);
            program(s.name, List.of(historyGet(plan, DAY, value)));
            success(run(s));
            consumed(s.name, 1);
            assertRows(s.name, List.of(expected(DAY.toString(), null, value)));
        }
    }

    @Test
    void readsInclusiveDaySlicesAndDoesNotRequireRemovedOptionalHistoryMetrics() throws Exception {
        Settings s = new Settings("three-days", "history");
        s.end = DAY.plusDays(2).toString();
        List<ObjectNode> steps = new ArrayList<>();
        List<JsonNode> rows = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            LocalDate day = DAY.plusDays(i);
            String value = history(",\"market_data\":null,\"day_marker\":" + i);
            steps.add(historyGet("public", day, value));
            rows.add(expected(day.toString(), null, value));
        }
        program(s.name, steps);
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, rows);
    }

    @Test
    void handlesLeapDayAcrossYearMonthBoundariesForPaidHistory() throws Exception {
        Settings s = new Settings("leap-days", "history");
        s.plan = "pro";
        s.start = "2024-02-28";
        s.end = "2024-03-01";
        List<ObjectNode> steps = new ArrayList<>();
        List<JsonNode> rows = new ArrayList<>();
        for (LocalDate d = LocalDate.parse(s.start);
                !d.isAfter(LocalDate.parse(s.end));
                d = d.plusDays(1)) {
            String value = history(",\"day\":\"" + d + "\"");
            steps.add(historyGet("pro", d, value));
            rows.add(expected(d.toString(), null, value));
        }
        program(s.name, steps);
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, rows);
    }

    @Test
    void keepsChartAndHistoryParametersOutOfTheOtherNativeEndpoint() throws Exception {
        Settings chart = new Settings("chart-ignore-dates", "market_chart");
        chart.start = "invalid-date";
        chart.end = "also-invalid";
        program(chart.name, List.of(chartGet("public", "vs_currency=usd&days=30", chart(""))));
        success(run(chart));
        consumed(chart.name, 1);
        Settings h = new Settings("history-ignore-chart", "history");
        h.days = "invalid-chart-days";
        h.currency = "INVALID";
        program(h.name, List.of(historyGet("public", DAY, history(""))));
        success(run(h));
        consumed(h.name, 1);
        assertRows(h.name, List.of(expected(DAY.toString(), null, history(""))));
    }

    @Test
    void normalizesFreeMaxSamplingToIts365DayPlanAndLeavesProMaxNative() throws Exception {
        for (String plan : List.of("public", "demo", "pro")) {
            Settings s = new Settings("max-" + plan, "market_chart");
            s.plan = plan;
            s.days = "max";
            String v = chart(",\"next\":\"https://coingecko-coins-trap.invalid/private\"");
            program(
                    s.name,
                    List.of(
                            chartGet(
                                    plan,
                                    "vs_currency=usd&days=" + (plan.equals("pro") ? "max" : "365"),
                                    v)));
            success(run(s));
            consumed(s.name, 1);
            assertRows(s.name, List.of(expected(null, "usd", v)));
        }
    }

    @Test
    void acceptsEmptyNativeChartArraysAsOneCompleteRootRecord() throws Exception {
        Settings s = new Settings("empty-chart", "market_chart");
        String v = "{\"prices\":[],\"market_caps\":[],\"total_volumes\":[]}";
        program(s.name, List.of(chartGet("public", "vs_currency=usd&days=30", v)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected(null, "usd", v)));
    }

    @Test
    void rejectsMalformedChartTuplesAndMissingArraysBeforePublishingAnyRoot() throws Exception {
        List<String> bad =
                List.of(
                        "{}",
                        "{\"prices\":null,\"market_caps\":[],\"total_volumes\":[]}",
                        "{\"prices\":[[1]],\"market_caps\":[],\"total_volumes\":[]}",
                        "{\"prices\":[[1,2,3]],\"market_caps\":[],\"total_volumes\":[]}",
                        "{\"prices\":[[-1,2]],\"market_caps\":[],\"total_volumes\":[]}",
                        "{\"prices\":[[1.5,2]],\"market_caps\":[],\"total_volumes\":[]}",
                        "{\"prices\":[[9223372036854775808,2]],\"market_caps\":[],\"total_volumes\":[]}",
                        "{\"prices\":[[1,\"2\"]],\"market_caps\":[],\"total_volumes\":[]}");
        for (int i = 0; i < bad.size(); i++) {
            Settings s = new Settings("bad-tuple-" + i, "market_chart");
            fails(
                    s,
                    List.of(chartGet("public", "vs_currency=usd&days=30", bad.get(i))),
                    "CoinGecko");
            assertRows(s.name, List.of());
        }
    }

    @Test
    void rejectsForeignMissingAndNontextualHistoricalIdsWithoutSilentSkipping() throws Exception {
        for (String bad :
                List.of(
                        "{}",
                        "{\"id\":null}",
                        "{\"id\":123}",
                        "{\"id\":\"ethereum\"}",
                        "[]",
                        "null")) {
            Settings s = new Settings("bad-history-" + Math.abs(bad.hashCode()), "history");
            fails(s, List.of(historyGet("public", DAY, bad)), "CoinGecko");
            assertRows(s.name, List.of());
        }
    }

    @Test
    void validatesPlanKeyResourceAndCoinPathBeforeAnyNetworkTraffic() throws Exception {
        Settings unknown = new Settings("unknown-plan", "market_chart");
        unknown.plan = "enterprise";
        fails(unknown, List.of(), "api_plan");
        Settings missing = new Settings("missing-key", "market_chart");
        missing.plan = "demo";
        missing.key = "";
        fails(missing, List.of(), "access_key");
        Settings publicKey = new Settings("public-key", "market_chart");
        publicKey.config = "/coingecko-coins-market_chart-key.conf";
        fails(publicKey, List.of(), "access_key");
        Settings keySpace = new Settings("key-space", "market_chart");
        keySpace.plan = "pro";
        keySpace.key = "with space";
        fails(keySpace, List.of(), "access_key");
        Settings resource = new Settings("bad-resource", "none");
        resource.config = "/coingecko-coins-market_chart.conf";
        fails(resource, List.of(), "resource");
        for (String coin : List.of("../private", "bitcoin/other", "%2e%2e", "bad coin", "")) {
            Settings s = new Settings("coin-" + Math.abs(coin.hashCode()), "market_chart");
            s.coin = coin;
            fails(s, List.of(), "coin_id");
        }
    }

    @Test
    void rejectsInvalidDateWindowsRetentionCapsAndUnfinishedSnapshotsBeforeHttp() throws Exception {
        Settings inverted = new Settings("inverted", "history");
        inverted.end = DAY.minusDays(1).toString();
        fails(inverted, List.of(), "CoinGecko");
        for (String bad :
                List.of("2025-02-29", "31-04-2025", "2026-13-01", "2026-11-28T00:00:00Z")) {
            Settings s = new Settings("date-" + Math.abs(bad.hashCode()), "history");
            s.start = bad;
            fails(s, List.of(), "start_date");
        }
        Settings retention = new Settings("retention", "history");
        retention.start = LocalDate.now(ZoneOffset.UTC).minusDays(366).toString();
        fails(retention, List.of(), "CoinGecko");
        Settings future = new Settings("future", "history");
        future.end = LocalDate.now(ZoneOffset.UTC).toString();
        fails(future, List.of(), "CoinGecko");
        Settings cap = new Settings("day-cap", "history");
        cap.end = DAY.plusDays(2).toString();
        cap.cap = 2;
        fails(cap, List.of(), "max_history_days");
    }

    @Test
    void rejectsNumericSamplingOutsideTheSelectedPlanAndInvalidCurrency() throws Exception {
        for (String days : List.of("0", "-1", "1.5", "366", "2147483648")) {
            Settings s = new Settings("days-" + days.replace('.', 'x'), "market_chart");
            s.days = days;
            fails(s, List.of(), "days");
        }
        Settings currency = new Settings("currency", "market_chart");
        currency.currency = "usd&secret=x";
        fails(currency, List.of(), "vs_currency");
    }

    @Test
    void honorsDeltaRetryAfterAndRejectsAnUnbudgetedSixtySecondFallback() throws Exception {
        Settings s = new Settings("retry-after", "market_chart");
        s.attempts = 2;
        program(
                s.name,
                List.of(
                        chartGet("public", "vs_currency=usd&days=30", "private-provider-message")
                                .put("status", 429)
                                .put("Retry-After", "1"),
                        chartGet("public", "vs_currency=usd&days=30", chart(""))));
        success(run(s));
        consumed(s.name, 2);
        delayAtLeast(s.name, 1000);
        Settings fallback = new Settings("fallback-deadline", "market_chart");
        fallback.attempts = 2;
        fallback.operation = 2500;
        fails(
                fallback,
                List.of(
                        chartGet("public", "vs_currency=usd&days=30", "private-provider-message")
                                .put("status", 429)),
                "CoinGecko");
        assertRows(fallback.name, List.of());
    }

    @Test
    void honorsHttpDateRetryAfterUsingThePeersCurrentUtcClock() throws Exception {
        Settings s = new Settings("retry-http-date", "market_chart");
        s.attempts = 2;
        program(
                s.name,
                List.of(
                        chartGet("public", "vs_currency=usd&days=30", "private-provider-message")
                                .put("status", 429)
                                .put("retry_after_date_seconds", 3),
                        chartGet("public", "vs_currency=usd&days=30", chart(""))));
        success(run(s));
        consumed(s.name, 2);
        delayAtLeast(s.name, 2000);
        assertRows(s.name, List.of(expected(null, "usd", chart(""))));
    }

    @Test
    void retriesOnlyTransientStatusesAndNeverTreatsProviderErrorsAsEmptyData() throws Exception {
        Settings s = new Settings("transient", "history");
        s.attempts = 2;
        program(
                s.name,
                List.of(
                        historyGet("public", DAY, "private-provider-message").put("status", 503),
                        historyGet("public", DAY, history(""))));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected(DAY.toString(), null, history(""))));
        for (int code : new int[] {400, 401, 403, 404}) {
            Settings denied = new Settings("denied-" + code, "market_chart");
            denied.plan = "pro";
            denied.attempts = 3;
            fails(
                    denied,
                    List.of(
                            chartGet("pro", "vs_currency=usd&days=30", "private-provider-message")
                                    .put("status", code)),
                    "CoinGecko");
        }
        Settings exhausted = new Settings("exhausted", "market_chart");
        exhausted.attempts = 2;
        ObjectNode bad =
                chartGet("public", "vs_currency=usd&days=30", "private-provider-message")
                        .put("status", 503);
        fails(exhausted, List.of(bad, bad), "CoinGecko");
    }

    @Test
    void supportsGzipAndBoundsBothWireAndDecodedResponseSizes() throws Exception {
        Settings s = new Settings("gzip", "market_chart");
        String v = chart(EXTRA);
        program(
                s.name,
                List.of(chartGet("public", "vs_currency=usd&days=30", v).put("mode", "gzip")));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected(null, "usd", v)));
        for (String mode : List.of("json", "gzip")) {
            Settings small = new Settings("oversize-" + mode, "market_chart");
            small.bytes = 1024;
            fails(
                    small,
                    List.of(
                            chartGet(
                                            "public",
                                            "vs_currency=usd&days=30",
                                            chart(",\"padding\":\"" + "x".repeat(4096) + "\""))
                                    .put("mode", mode)),
                    "CoinGecko");
            assertRows(small.name, List.of());
        }
    }

    @Test
    void rejectsDuplicateTrailingMalformedJsonAndInvalidUtf8OrEncodings() throws Exception {
        for (String bad : List.of("{broken", chart("") + " {}", chart(",\"prices\":[]"))) {
            Settings s = new Settings("bad-json-" + Math.abs(bad.hashCode()), "market_chart");
            fails(s, List.of(chartGet("public", "vs_currency=usd&days=30", bad)), "CoinGecko");
            assertRows(s.name, List.of());
        }
        Settings utf = new Settings("utf8", "market_chart");
        fails(
                utf,
                List.of(
                        chartGet("public", "vs_currency=usd&days=30", "")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(
                                                        new byte[] {
                                                            '{',
                                                            '"',
                                                            'x',
                                                            '"',
                                                            ':',
                                                            '"',
                                                            (byte) 0xc3,
                                                            (byte) 0x28,
                                                            '"',
                                                            '}'
                                                        }))),
                "CoinGecko");
        fails(
                new Settings("encoding", "market_chart"),
                List.of(
                        chartGet("public", "vs_currency=usd&days=30", chart(""))
                                .put("encoding", "br")),
                "CoinGecko");
    }

    @Test
    void checksCertificateTrustHostnameAndRefusesCrossHostCredentialRedirects() throws Exception {
        Settings ca = new Settings("wrong-ca", "market_chart");
        ca.plan = "pro";
        ca.trust = wrongTrust;
        fails(ca, List.of(), "CoinGecko");
        selectIdentity("wrong-name");
        try {
            Settings san = new Settings("wrong-san", "market_chart");
            san.trust = wrongNameTrust;
            fails(san, List.of(), "CoinGecko");
        } finally {
            selectIdentity("trusted");
        }
        Settings redirect = new Settings("redirect", "market_chart");
        redirect.plan = "pro";
        fails(
                redirect,
                List.of(
                        chartGet("pro", "vs_currency=usd&days=30", "")
                                .put("status", 302)
                                .put("mode", "redirect")),
                "CoinGecko");
    }

    @Test
    void boundsContinuousResponseTrafficAtItsOverallDeadline() throws Exception {
        Settings s = new Settings("deadline", "market_chart");
        s.request = 2000;
        s.operation = 3000;
        fails(
                s,
                List.of(
                        chartGet("public", "vs_currency=usd&days=30", chart(""))
                                .put("mode", "trickle")),
                "CoinGecko");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(s.name + ".disconnect"));
        long start = Long.parseLong(engine.lines(s.name + ".started").get(0)),
                end = Long.parseLong(engine.lines(s.name + ".disconnect").get(0));
        assertTrue(end - start < 6000);
        assertRows(s.name, List.of());
    }

    @Test
    void cancelsAnActualEngineJobWithoutPublishingAPartialRoot() throws Exception {
        Settings s = new Settings("cancel", "market_chart");
        program(
                s.name,
                List.of(
                        chartGet("public", "vs_currency=usd&days=30", chart(""))
                                .put("mode", "trickle")));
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
            assertRows(s.name, List.of());
            consumed(s.name, 1);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void restoresOnlyThePendingWholeHistoricalDateAfterAnActualSavepoint() throws Exception {
        Settings s = new Settings("day-savepoint", "history");
        s.end = DAY.plusDays(1).toString();
        String a = history(",\"phase\":\"committed\""), b = history(",\"phase\":\"pending\"");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                historyGet("public", DAY, a),
                                historyGet("public", DAY.plusDays(1), b).put("mode", "partial")));
        assertRows(s.name, List.of(expected(DAY.toString(), null, a)));
        program("day-restored", List.of(historyGet("public", DAY.plusDays(1), b)));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("day-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected(DAY.toString(), null, a),
                        expected(DAY.plusDays(1).toString(), null, b)));
    }

    @Test
    void reissuesAnUncommittedChartRootAfterAnActualSavepoint() throws Exception {
        Settings s = new Settings("chart-savepoint", "market_chart");
        String value = chart(EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                chartGet("public", "vs_currency=usd&days=30", value)
                                        .put("mode", "partial")));
        assertRows(s.name, List.of());
        program("chart-restored", List.of(chartGet("public", "vs_currency=usd&days=30", value)));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("chart-restored", 1);
        assertRows(s.name, List.of(expected(null, "usd", value)));
    }

    @Test
    void restoresATerminalSourceWithoutAuthenticatedTrafficOrDuplicateCommittedRows()
            throws Exception {
        Settings s = new Settings("terminal-savepoint", "market_chart");
        String row = chart(EXTRA);
        List<JsonNode> wanted = List.of(expected(null, "usd", row));
        program(s.name, List.of(chartGet("public", "vs_currency=usd&days=30", row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(
                        () ->
                                engine.executeJob(
                                        "/coingecko-coins-terminal.conf", id, s.variables()));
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
        consumed(s.name, 1);
        program("terminal-restored", List.of());
        Future<Container.ExecResult> resumed =
                tasks.submit(
                        () ->
                                engine.restoreJob(
                                        "/coingecko-coins-terminal.conf", id, s.variables()));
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
    void probesFrozenUtcAvailabilityScopeAndWholeDateAtomicityInThePackagedReader()
            throws Exception {
        for (String mode :
                List.of("resume", "clock-before", "clock-after", "default-empty", "zero")) {
            List<ObjectNode> steps = new ArrayList<>();
            if (mode.equals("resume")) {
                steps.add(historyGet("pro", LocalDate.of(2024, 2, 28), history("")));
                steps.add(historyGet("pro", LocalDate.of(2024, 2, 29), history("")));
            }
            if (mode.equals("clock-before")) {
                steps.add(historyGet("public", LocalDate.of(2026, 11, 26), history("")));
            }
            if (mode.equals("clock-after")) {
                steps.add(historyGet("public", LocalDate.of(2026, 11, 26), history("")));
                steps.add(historyGet("public", LocalDate.of(2026, 11, 27), history("")));
            }
            String name = "probe-" + mode;
            program(name, steps);
            success(engine.probe(mode));
            consumed(name, steps.size());
        }
    }

    private static String chart(String extra) {
        return "{\"prices\":[[1700000000000,0],[1700000000000,null],[1700000000001,123456789012345678.123456789]],\"market_caps\":[[1700000000000,9223372036854775808]],\"total_volumes\":[[1700000000000,0]]"
                + extra
                + "}";
    }

    private static String history(String extra) {
        return "{\"id\":\"bitcoin\",\"symbol\":\"btc\",\"name\":\"Bitcoin\"" + extra + "}";
    }

    private static String legacy(LocalDate date) {
        return date.format(DateTimeFormatter.ofPattern("dd-MM-uuuu"));
    }

    private static ObjectNode chartGet(String plan, String query, String body) {
        return get(plan, "market_chart", query, body);
    }

    private static ObjectNode historyGet(String plan, LocalDate date, String body) {
        return get(
                plan,
                "history",
                "date=" + (plan.equals("demo") ? legacy(date) : date.toString()),
                body);
    }

    private static ObjectNode get(String plan, String endpoint, String query, String body) {
        return JSON.createObjectNode()
                .put(
                        "host",
                        plan.equals("pro") ? CoinGeckoCoinsPeer.PRO_HOST : CoinGeckoCoinsPeer.HOST)
                .put("plan", plan)
                .put("path", BASE + endpoint)
                .put("query", query)
                .put("response", body);
    }

    private static JsonNode expected(String date, String currency, String body) throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("coin_id", "bitcoin")
                        .put("date", date)
                        .put("vs_currency", currency);
        row.set("data", JSON.readTree(body));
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
            assertTrue(parsed.isObject() && parsed.size() == 4, line);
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
        assertFalse(output.contains(CoinGeckoCoinsPeer.TOKEN), "data API key leaked");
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
                                CoinGeckoCoinsPeer.PASSWORD,
                                "-keypass",
                                CoinGeckoCoinsPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CoinGeckoCoinsPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/coingecko-coins-peer/" + name + ".pem";
    }

    /**
     * Supplies independent native API options to real engine jobs without shell interpolation.
     *
     * <p>Variables are passed as separate arguments and include synthetic credentials only.
     */
    private static final class Settings {
        final String name;
        final String resource;
        String plan = "public",
                key = CoinGeckoCoinsPeer.TOKEN,
                coin = "bitcoin",
                currency = "usd",
                days = "30";
        String start = DAY.toString(), end = DAY.toString(), trust = CoinGeckoCoinsIT.trust;
        int request = 60000, operation = 70000, attempts = 1, bytes = 8388608, cap = 10000;
        String config;

        Settings(String name, String resource) {
            this.name = name;
            this.resource = resource;
        }

        String file() {
            return config != null
                    ? config
                    : "/coingecko-coins-"
                            + resource
                            + (plan.equals("public") ? "" : "-key")
                            + ".conf";
        }

        String[] variables() {
            return new String[] {
                "api.output=" + name,
                "api.resource=" + resource,
                "api.plan=" + plan,
                "api.key=" + key,
                "api.coin=" + coin,
                "api.currency=" + currency,
                "api.days=" + days,
                "api.start=" + start,
                "api.end=" + end,
                "api.cap=" + cap,
                "api.certificate=" + trust,
                "api.read_timeout=" + request,
                "api.deadline=" + operation,
                "api.attempts=" + attempts,
                "api.bytes=" + bytes
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/coingecko-coins-peer";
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
            container.withExtraHost(CoinGeckoCoinsPeer.HOST, "127.0.0.1");
            container.withExtraHost(CoinGeckoCoinsPeer.PRO_HOST, "127.0.0.1");
            container.withExtraHost("coingecko-coins-trap.invalid", "127.0.0.1");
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
                stage(container, CoinGeckoCoinsPeer.class);
                stage(container, CoinGeckoCoinsRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java CoinGeckoCoins fixture", failure);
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
                    CoinGeckoCoinsPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/coingecko-coins-history.conf",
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
                    CoinGeckoCoinsRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/coingecko-coins-" + name;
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
