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
package org.apache.seatunnel.e2e.connector.coinapi;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiRecoveryProbe;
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
 * Executes CoinAPI source jobs using a packaged Zeta engine and a separate HTTPS peer.
 *
 * <p>Literal wire scenarios cover bounded historical reads, time subdivision, and recovery.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CoinApiIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static final String EXTRA =
            ",\"extra\":{\"unicode\":\"数据🌏\",\"nullable\":null,\"array\":[false,null,[1,2]],\"integer\":9223372036854775808,\"decimal\":123456789012345678.12345678900}";
    private static String trust, wrongTrust, wrongNameTrust;
    @TempDir static Path directory;
    private final ExecutorService tasks = Executors.newCachedThreadPool();
    private Engine engine;
    private Future<Container.ExecResult> peer;
    private String active;

    @BeforeAll
    void startsOnlyOwnedTlsAndEngineServices() throws Exception {
        trust = identity("trusted", CoinApiPeer.HOST);
        wrongTrust = identity("untrusted", CoinApiPeer.HOST);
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

    private static final String SYMBOL = "FIXTURE_SPOT_ASSET_USD";
    private static final String OHLCV = "ohlcv_historical_data";
    private static final String TRADES = "trades_historical_data";
    private static final String QUOTES = "quotes_historical_data";
    private static final String T0 = second(0);
    private static final String T1 = second(1);
    private static final String T2 = second(2);
    private static final String T3 = second(3);
    private static final String T4 = second(4);

    @Test
    void readsAllThreeNativeRoutesAndRetainsTiedTradeAndQuoteRows() throws Exception {
        Settings s = new Settings("all-resources");
        String bar = candle(T0, T1, EXTRA);
        String aId = "12345678-1111-4000-8000-123456789001";
        String bId = "12345678-1111-4000-8000-123456789002";
        String a = trade(aId, T1, ",\"price\":102.123456789000");
        String b = trade(bId, T1, ",\"size\":null");
        String q = quote(T2, ",\"ask_price\":123.4500,\"bid_size\":0.00,\"ask_size\":null");
        program(
                s.name,
                List.of(
                        window("ohlcv", T0, T4, 4, bar),
                        window("trades", T0, T4, 4, a, b),
                        window("quotes", T0, T4, 4, q, q)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected(OHLCV, T0, SYMBOL, T0, bar),
                        expected(TRADES, aId, SYMBOL, T1, a),
                        expected(TRADES, bId, SYMBOL, T1, b),
                        expected(QUOTES, null, SYMBOL, T2, q),
                        expected(QUOTES, null, SYMBOL, T2, q)));
    }

    @Test
    void encodesTheSymbolOnceAndRetainsItsNativeIdentity() throws Exception {
        Settings s = new Settings("encoded-symbol", TRADES);
        s.symbol = "MOCK/A B?C%#+";
        String raw =
                "{\"symbol_id\":\"MOCK/A B?C%#+\",\"time_exchange\":\""
                        + T1
                        + "\",\"uuid\":null,\"price\":201.10}";
        program(
                s.name,
                List.of(
                        get(
                                "/v1/trades/MOCK%2FA%20B%3FC%25%23%2B/history",
                                bounds(T0, T4, 4), raw)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected(TRADES, null, s.symbol, T1, raw)));
    }

    @Test
    void normalizesOffsetsWithoutLosingSevenFractionalDigits() throws Exception {
        Settings s = new Settings("time-offset", QUOTES);
        s.start = "2024-02-01T01:00:00+01:00";
        s.end = "2024-02-01T08:00:04+08:00";
        String q = quote("2024-02-01T01:00:00.1234567+01:00", ",\"ask_price\":1.2345678900");
        program(s.name, List.of(window("quotes", T0, T4, 4, q)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected(QUOTES, null, SYMBOL, tick(1234567), q)));
    }

    @Test
    void slicesTheInitialRangeAndEmitsBoundaryRowsOnlyInTheirOwnWindow() throws Exception {
        Settings s = new Settings("initial-slices", QUOTES);
        s.sliceSeconds = 1;
        s.end = T3;
        String a = quote(T0, ",\"ask_price\":1"), b = quote(T1, ",\"ask_price\":2");
        String c = quote(T2, ",\"ask_price\":3"), outside = quote(T3, ",\"ask_price\":4");
        program(
                s.name,
                List.of(
                        window("quotes", T0, T1, 4, a, b),
                        window("quotes", T1, T2, 4, b, c),
                        window("quotes", T2, T3, 4, c, outside)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected(QUOTES, null, SYMBOL, T0, a),
                        expected(QUOTES, null, SYMBOL, T1, b),
                        expected(QUOTES, null, SYMBOL, T2, c)));
    }

    @Test
    void filtersNearbyFallbackBarsAndCountsThemBeforeDecidingSaturation() throws Exception {
        String earlier = candle(T0, T1, ",\"trades_count\":1"), later = candle(T3, T4, "");
        for (int limit : List.of(2, 4)) {
            Settings s = new Settings("fallback-" + limit, OHLCV);
            s.start = T1;
            s.end = T3;
            s.limit = limit;
            List<ObjectNode> steps =
                    new ArrayList<>(List.of(window("ohlcv", T1, T3, limit, earlier, later)));
            if (limit == 2) {
                steps.addAll(
                        List.of(
                                window("ohlcv", T1, T2, 2, earlier),
                                window("ohlcv", T2, T3, 2, later)));
            }
            program(s.name, steps);
            success(run(s));
            consumed(s.name, steps.size());
            assertRows(s.name, List.of());
        }
    }

    @Test
    void subdividesSaturatedIntervalsAndResolvesNestedSlicesBeforePublishing() throws Exception {
        Settings s = new Settings("nested-subdivision", QUOTES);
        s.limit = 2;
        String a = quote(tick(1234567), ",\"ask_price\":1"), b = quote(T1, ",\"ask_price\":2");
        String c = quote(T2, ",\"ask_price\":3");
        program(
                s.name,
                List.of(
                        window("quotes", T0, T4, 2, a, b),
                        window("quotes", T0, T2, 2, a, b),
                        window("quotes", T0, T1, 2, a),
                        window("quotes", T1, T2, 2, b),
                        window("quotes", T2, T4, 2, c)));
        success(run(s));
        consumed(s.name, 5);
        assertRows(
                s.name,
                List.of(
                        expected(QUOTES, null, SYMBOL, tick(1234567), a),
                        expected(QUOTES, null, SYMBOL, T1, b),
                        expected(QUOTES, null, SYMBOL, T2, c)));
    }

    @Test
    void failsAnIrreducibleSaturatedWindowWithoutSilentlyDroppingSameTickQuotes() throws Exception {
        Settings s = new Settings("single-tick-cap", QUOTES);
        s.end = tick(1);
        s.limit = 2;
        String q = quote(T0, ",\"bid_price\":1");
        fails(s, List.of(window("quotes", T0, tick(1), 2, q, q)), "minimum time slice");
        assertRows(s.name, List.of());
    }

    @Test
    void limitsLogicalWindowReadsAndAcceptsAnEmptyTimeRangeWithoutTraffic() throws Exception {
        Settings cap = new Settings("scan-budget", QUOTES);
        cap.maxWindows = 1;
        cap.limit = 2;
        fails(
                cap,
                List.of(window("quotes", T0, T4, 2, quote(T0, ""), quote(T1, ""))),
                "max_windows_per_scan");
        assertRows(cap.name, List.of());
        Settings empty = new Settings("empty-range");
        empty.end = T0;
        program(empty.name, List.of());
        success(run(empty));
        consumed(empty.name, 0);
        assertRows(empty.name, List.of());
    }

    @Test
    void rejectsWrongSymbolInvalidTimeOrderAndOffSliceMarketEvents() throws Exception {
        int index = 0;
        for (String raw :
                List.of(
                        quote(T1, "").replace(SYMBOL, "FOREIGN"),
                        "{\"symbol_id\":\"" + SYMBOL + "\"}",
                        quote("2024-02-01T00:00:00.123456789Z", ""),
                        quote("2024-02-01T00:00:60Z", ""),
                        quote("2024-01-31T23:59:59.9999999Z", ""),
                        quote("2024-02-01T00:00:04.0000001Z", ""))) {
            Settings s = new Settings("bad-event-" + index++, QUOTES);
            fails(s, List.of(window("quotes", T0, T4, 4, raw)), "CoinAPI");
            assertRows(s.name, List.of());
        }
        Settings unsorted = new Settings("unsorted", QUOTES);
        fails(
                unsorted,
                List.of(window("quotes", T0, T4, 4, quote(T1, ""), quote(T0, ""))),
                "not in ascending order");
        assertRows(unsorted.name, List.of());
        fails(
                new Settings("bad-candle", OHLCV),
                List.of(window("ohlcv", T0, T4, 4, candle(T2, T1, ""))),
                "invalid candle time range");
    }

    @Test
    void rejectsOverfullArraysAndInvalidNativeTradeIds() throws Exception {
        Settings tooMany = new Settings("overfull", QUOTES);
        tooMany.limit = 2;
        fails(
                tooMany,
                List.of(window("quotes", T0, T4, 2, quote(T0, ""), quote(T1, ""), quote(T2, ""))),
                "response exceeds the requested limit");
        assertRows(tooMany.name, List.of());
        fails(
                new Settings("bad-trade-id", TRADES),
                List.of(
                        window(
                                "trades",
                                T0,
                                T4,
                                4,
                                "{\"time_exchange\":\"" + T1 + "\",\"uuid\":42}")),
                "invalid native trade UUID");
    }

    @Test
    void rejectsSandboxOutOfRangeTimeAndInvalidOptionsBeforeAnyRequest() throws Exception {
        Settings sandbox = new Settings("sandbox", QUOTES);
        sandbox.environment = "sandbox";
        fails(sandbox, List.of(), "environment");
        Settings reversed = new Settings("reversed", QUOTES);
        reversed.end = "2024-01-30T00:00:00Z";
        fails(reversed, List.of(), "end_date");
        Settings future = new Settings("future", QUOTES);
        future.end = "2999-01-01T00:00:00Z";
        fails(future, List.of(), "end_date");
        Settings precise = new Settings("unsupported-precision", QUOTES);
        precise.start = "2024-02-01T00:00:00.123456789Z";
        fails(precise, List.of(), "start_date");
        Settings noPeriod = new Settings("no-period", OHLCV);
        noPeriod.period = "";
        fails(noPeriod, List.of(), "period");
        Settings dotSegment = new Settings("invalid-symbol", TRADES);
        dotSegment.symbol = "..";
        fails(dotSegment, List.of(), "symbol_id");
        Settings beyondLimit = new Settings("limit-range", QUOTES);
        beyondLimit.limit = 100001;
        fails(beyondLimit, List.of(), "limit");
        fails(new Settings("unknown-resource", "quotes"), List.of(), "resources");
        fails(new Settings("duplicate-resource", QUOTES, QUOTES), List.of(), "resources");
    }

    @Test
    void reportsHttpAndEnvelopeFailuresWithoutCredentialOrResponseLeakage() throws Exception {
        for (int status : List.of(401, 403, 404, 500)) {
            fails(
                    new Settings("http-" + status, QUOTES),
                    List.of(
                            window("quotes", T0, T4, 4)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        fails(
                new Settings("error-envelope", QUOTES),
                List.of(
                        window("quotes", T0, T4, 4)
                                .put(
                                        "response",
                                        "{\"error\":\"private-provider-message\",\"items\":[]}")),
                "native history array");
    }

    @Test
    void honorsRetryAfterAndIsoResetAndBoundsRetryAttemptsAndWaits() throws Exception {
        Settings retry = new Settings("retry-after", QUOTES);
        retry.retries = 1;
        program(
                retry.name,
                List.of(
                        window("quotes", T0, T4, 4).put("status", 429).put("Retry-After", "1"),
                        window("quotes", T0, T4, 4)));
        success(run(retry));
        consumed(retry.name, 2);
        delayAtLeast(retry.name, 1000);
        Settings reset = new Settings("iso-reset", QUOTES);
        reset.retries = 1;
        program(
                reset.name,
                List.of(
                        window("quotes", T0, T4, 4)
                                .put("status", 429)
                                .put("reset_after_seconds", 3),
                        window("quotes", T0, T4, 4)));
        success(run(reset));
        consumed(reset.name, 2);
        delayAtLeast(reset.name, 2500);
        Settings wait = new Settings("retry-wait-cap", QUOTES);
        wait.retries = 1;
        wait.retryDelay = 250;
        fails(
                wait,
                List.of(
                        window("quotes", T0, T4, 4)
                                .put("status", 429)
                                .put("reset_after_seconds", 5)),
                "max_retry_delay_ms");
        Settings exhausted = new Settings("retry-exhausted", QUOTES);
        exhausted.retries = 1;
        ObjectNode unavailable = window("quotes", T0, T4, 4).put("status", 503);
        fails(exhausted, List.of(unavailable, unavailable), "2 attempts");
    }

    @Test
    void pacesSuccessiveMarketWindowAttempts() throws Exception {
        Settings s = new Settings("request-pacing", QUOTES);
        s.sliceSeconds = 2;
        s.interval = 650;
        program(s.name, List.of(window("quotes", T0, T2, 4), window("quotes", T2, T4, 4)));
        success(run(s));
        consumed(s.name, 2);
        delayAtLeast(s.name, 550);
    }

    @Test
    void verifiesTrustedCertificatesAndHostnamesAndRefusesRedirects() throws Exception {
        Settings ca = new Settings("wrong-ca", QUOTES);
        ca.trust = wrongTrust;
        fails(ca, List.of(), "certificate");
        selectIdentity("wrong-name");
        try {
            Settings san = new Settings("wrong-name", QUOTES);
            san.trust = wrongNameTrust;
            fails(san, List.of(), "certificate");
        } finally {
            selectIdentity("trusted");
        }
        fails(
                new Settings("redirect", QUOTES),
                List.of(window("quotes", T0, T4, 4).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void validatesGzipUtf8AndWireAndDecodedBodyLimits() throws Exception {
        Settings s = new Settings("gzip", QUOTES);
        String q = quote(T1, EXTRA);
        program(
                s.name,
                List.of(
                        window("quotes", T0, T4, 4, q)
                                .put("mode", "gzip")
                                .put("mime", "text/plain; charset=utf-8")));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected(QUOTES, null, SYMBOL, T1, q)));
        for (String mode : List.of("json", "gzip")) {
            Settings tiny = new Settings("body-" + mode, QUOTES);
            tiny.bytes = 256;
            fails(
                    tiny,
                    List.of(
                            window(
                                            "quotes",
                                            T0,
                                            T4,
                                            4,
                                            quote(T1, ",\"raw\":\"" + "x".repeat(6000) + "\""))
                                    .put("mode", mode)),
                    "max_response_bytes");
        }
        byte[] invalid = new byte[] {'[', '{', '"', (byte) 0xff, '"', ':', '0', '}', ']'};
        fails(
                new Settings("utf8", QUOTES),
                List.of(
                        window("quotes", T0, T4, 4)
                                .put("bytes", Base64.getEncoder().encodeToString(invalid))),
                "UTF-8");
        fails(
                new Settings("json-trailing", QUOTES),
                List.of(window("quotes", T0, T4, 4).put("response", "[] {}")),
                "JSON");
    }

    @Test
    void disconnectsTricklingResponsesAtTheAttemptDeadline() throws Exception {
        Settings s = new Settings("deadline", QUOTES);
        s.request = 2000;
        s.operation = 3000;
        fails(s, List.of(window("quotes", T0, T4, 4).put("mode", "trickle")), "CoinAPI");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(s.name + ".disconnect"));
        long start = Long.parseLong(engine.lines(s.name + ".started").get(0));
        long end = Long.parseLong(engine.lines(s.name + ".disconnect").get(0));
        assertTrue(end - start < 6000L);
        assertRows(s.name, List.of());
    }

    @Test
    void cancelsARealJobDuringAnUnfinishedMarketResponse() throws Exception {
        Settings s = new Settings("cancel", QUOTES);
        program(s.name, List.of(window("quotes", T0, T4, 4).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/coinapi.conf", id, s.variables()));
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
    void resumesTheRightHalfWithoutRefetchingTheSaturatedParentOrCommittedLeft() throws Exception {
        Settings s = new Settings("bisection-savepoint", QUOTES);
        s.limit = 2;
        String a = quote(T0, ",\"bid_price\":1"), b = quote(T2, ",\"bid_price\":2");
        ObjectNode right = window("quotes", T2, T4, 2, b);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                window("quotes", T0, T4, 2, a, b),
                                window("quotes", T0, T2, 2, a),
                                right.deepCopy().put("mode", "partial")));
        program("right-restored", List.of(right));
        success(engine.restoreJob("/coinapi.conf", id, s.variables()));
        consumed("right-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected(QUOTES, null, SYMBOL, T0, a),
                        expected(QUOTES, null, SYMBOL, T2, b)));
    }

    @Test
    void resumesTheNextResourceWithoutReopeningACompletedCandleScan() throws Exception {
        Settings s = new Settings("resource-savepoint", OHLCV, TRADES);
        String bar = candle(T0, T1, ""), idField = "12345678-1111-4000-8000-123456789099";
        String trade = trade(idField, T2, ",\"price\":1.444");
        ObjectNode next = window("trades", T0, T4, 4, trade);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                window("ohlcv", T0, T4, 4, bar),
                                next.deepCopy().put("mode", "partial")));
        program("resource-restored", List.of(next));
        success(engine.restoreJob("/coinapi.conf", id, s.variables()));
        consumed("resource-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected(OHLCV, T0, SYMBOL, T0, bar),
                        expected(TRADES, idField, SYMBOL, T2, trade)));
    }

    @Test
    void restoresTerminalHistoryWithZeroProviderRequestsAndNoDuplicateRows() throws Exception {
        Settings s = new Settings("terminal-savepoint", QUOTES);
        String row = quote(T1, ",\"bid_price\":2.00");
        List<JsonNode> wanted = List.of(expected(QUOTES, null, SYMBOL, T1, row));
        program(s.name, List.of(window("quotes", T0, T4, 4, row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/coinapi-terminal.conf", id, s.variables()));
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
                tasks.submit(() -> engine.restoreJob("/coinapi-terminal.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long before = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > before);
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
    void verifiesExactMidWindowReplayAndFilteredBarDigestInThePackagedReader() throws Exception {
        List<String> rows = new ArrayList<>();
        for (int i = 1; i <= 33; ++i) {
            rows.add(
                    quote(
                            tick(i),
                            ",\"bid_price\":1.200,\"description\":\"synthetic-response-record\""));
        }
        for (String mode : List.of("resume", "changed-prefix", "changed-suffix")) {
            List<String> replay = new ArrayList<>(rows);
            if (mode.equals("changed-prefix")) {
                replay.set(0, replay.get(0).replace("1.200", "1.400"));
            }
            if (mode.equals("changed-suffix")) {
                replay.set(32, replay.get(32).replace("1.200", "1.400"));
            }
            String name = "reader-" + mode;
            program(
                    name,
                    List.of(
                            window("quotes", T0, T4, 50, rows.toArray(new String[0])),
                            window("quotes", T0, T4, 50, replay.toArray(new String[0]))));
            success(engine.probe(mode));
            consumed(name, 2);
        }
        String filtered = candle(T0, T1, ",\"trades_count\":1");
        String changed = candle(T0, T1, ",\"trades_count\":2");
        String output = candle(T1, T2, "");
        program(
                "reader-filtered",
                List.of(
                        window("ohlcv", T1, T4, 50, filtered, output),
                        window("ohlcv", T1, T4, 50, changed, output)));
        success(engine.probe("changed-filtered"));
        consumed("reader-filtered", 2);
        program("reader-zero", List.of());
        success(engine.probe("zero"));
        consumed("reader-zero", 0);
    }

    private static String second(int seconds) {
        return String.format(Locale.ROOT, "2024-02-01T00:00:%02d.0000000Z", seconds);
    }

    private static String tick(int ticks) {
        return String.format(Locale.ROOT, "2024-02-01T00:00:00.%07dZ", ticks);
    }

    private static String candle(String start, String end, String extra) {
        return "{\"time_period_start\":\""
                + start
                + "\",\"time_period_end\":\""
                + end
                + "\""
                + extra
                + "}";
    }

    private static String trade(String uuid, String when, String extra) {
        return "{\"symbol_id\":\""
                + SYMBOL
                + "\",\"uuid\":\""
                + uuid
                + "\",\"time_exchange\":\""
                + when
                + "\",\"time_coinapi\":\"2024-02-02T00:00:00.8765432Z\""
                + extra
                + "}";
    }

    private static String quote(String when, String extra) {
        return "{\"symbol_id\":\""
                + SYMBOL
                + "\",\"time_exchange\":\""
                + when
                + "\",\"time_coinapi\":\"2024-02-02T00:00:00.8765432Z\""
                + extra
                + "}";
    }

    private static ObjectNode window(
            String route, String lower, String upper, int limit, String... rows) {
        String query = bounds(lower, upper, limit);
        if (route.equals("ohlcv")) {
            query += "&period_id=1SEC";
        }
        return get("/v1/" + route + "/" + SYMBOL + "/history", query, rows);
    }

    private static String bounds(String lower, String upper, int limit) {
        return "time_start=" + lower + "&time_end=" + upper + "&limit=" + limit;
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/coinapi.conf", id, s.variables()));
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

    private static ObjectNode get(String path, String query, String... rows) {
        return JSON.createObjectNode()
                .put("path", path)
                .put("query", query)
                .put("response", "[" + String.join(",", rows) + "]");
    }

    private static JsonNode expected(
            String resource, String id, String symbol, String eventTime, String payload)
            throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("id", id)
                        .put("symbol_id", symbol)
                        .put("event_time", eventTime);
        row.set("record", JSON.readTree(payload));
        return row;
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
        return engine.executeJob("/coinapi.conf", jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(CoinApiPeer.TOKEN), "data API key leaked");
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
                                CoinApiPeer.PASSWORD,
                                "-keypass",
                                CoinApiPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CoinApiPeer.PASSWORD.toCharArray());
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
     * Synthetic job settings with explicit time-slice and transport limits.
     *
     * <p>Each invocation passes a fresh argument array to the real engine container.
     */
    private static final class Settings {
        final String name;
        final String[] resources;
        String trust = CoinApiIT.trust;
        String token = CoinApiPeer.TOKEN;
        int request = 60000;
        int operation = 70000;
        int retries;
        int interval;
        int retryDelay = 60000;
        int bytes = 8388608;
        String symbol = SYMBOL;
        String start = "2024-02-01T00:00:00";
        String end = "2024-02-01T00:00:04Z";
        String environment = "production";
        String period = "1SEC";
        int limit = 4;
        int sliceSeconds = 86400;
        int maxWindows = 10000;

        Settings(String name, String... resources) {
            this.name = name;
            this.resources = resources;
        }

        String[] variables() {
            ArrayNode selection = JSON.createArrayNode();
            for (String resource : resources) {
                selection.add(resource);
            }
            List<String> values =
                    new ArrayList<>(
                            List.of(
                                    "api.output=" + name,
                                    "api.resources=" + selection,
                                    "api.token=" + token,
                                    "api.certificate=" + trust,
                                    "api.request_timeout=" + request,
                                    "api.operation_timeout=" + operation,
                                    "api.retries=" + retries,
                                    "api.retry_delay=" + retryDelay,
                                    "api.bytes=" + bytes,
                                    "api.symbol=" + symbol,
                                    "api.start=" + start,
                                    "api.end=" + end,
                                    "api.environment=" + environment,
                                    "api.period=" + period,
                                    "api.limit=" + limit,
                                    "api.slice_seconds=" + sliceSeconds,
                                    "api.max_windows=" + maxWindows,
                                    "api.interval=" + interval));
            return values.toArray(new String[0]);
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/coinapi-peer";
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
            container.withExtraHost(CoinApiPeer.HOST, "127.0.0.1");
            container.withExtraHost("coinapi-trap.invalid", "127.0.0.1");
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
                stage(container, CoinApiPeer.class);
                stage(container, CoinApiRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java CoinApi fixture", failure);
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
                    CoinApiPeer.class.getName(),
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
                    CoinApiRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/coinapi-" + name;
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
