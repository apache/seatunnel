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
package org.apache.seatunnel.e2e.connector.coinmarketcap;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapRecoveryProbe;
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
 * Executes CoinMarketCap source jobs using a packaged Zeta engine and a separate HTTPS peer.
 *
 * <p>Literal wire scenarios cover latest and historical payloads, paging, and recovery.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CoinMarketCapIT extends TestSuiteBase {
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
        trust = identity("trusted", CoinMarketCapPeer.HOST);
        wrongTrust = identity("untrusted", CoinMarketCapPeer.HOST);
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

    private static final String CATEGORIES = "categories";
    private static final String LISTING = "listing";
    private static final String QUOTES = "quotes";
    private static final String FIAT = "fiat";
    private static final String EXCHANGE = "exchange";

    @Test
    void readsAllFiveLatestResourcesWithNativeArraysAndMultipleMatchesForOneTicker()
            throws Exception {
        Settings s = new Settings("all-latest");
        s.symbols = List.of("duP$", "btc");
        s.conversions = List.of("USD", "EUR");
        String c = category("native-category-id", EXTRA);
        String l =
                asset(
                        1,
                        "BTC",
                        ",\"quote\":[{\"id\":2781,\"symbol\":\"USD\",\"price\":1.2345678900},{\"id\":2790,\"symbol\":\"EUR\",\"price\":1.0000}]");
        String a = asset(2, "DUP$", ",\"quote\":[],\"platform\":null");
        String b =
                asset(3, "DUP$", ",\"quote\":[{\"id\":2781,\"symbol\":\"USD\",\"price\":0.1000}]");
        String q = asset(1, "BTC", ",\"quote\":[]");
        String f = asset(2781, "USD", ",\"name\":\"United States Dollar\",\"sign\":\"$\"");
        String e =
                exchange(
                        270,
                        ",\"slug\":\"fixture-exchange\",\"is_active\":1,\"last_historical_data\":null");
        List<ObjectNode> steps =
                List.of(
                        list(s, CATEGORIES, 1, c),
                        list(s, CATEGORIES, 2),
                        list(s, LISTING, 1, l),
                        list(s, LISTING, 2),
                        quotes(s, false, array(a, b, q)),
                        list(s, FIAT, 1, f),
                        list(s, FIAT, 2),
                        list(s, EXCHANGE, 1, e),
                        list(s, EXCHANGE, 2));
        program(s.name, steps);
        success(run(s));
        consumed(s.name, steps.size());
        assertRows(
                s.name,
                List.of(
                        wanted(s, CATEGORIES, "native-category-id", null, c),
                        wanted(s, LISTING, "1", "BTC", l),
                        wanted(s, QUOTES, "2", "DUP$", a),
                        wanted(s, QUOTES, "3", "DUP$", b),
                        wanted(s, QUOTES, "1", "BTC", q),
                        wanted(s, FIAT, "2781", "USD", f),
                        wanted(s, EXCHANGE, "270", null, e)));
    }

    @Test
    void readsAllFiveResourcesInHistoricalModeAndPreservesEachNativeQuoteTimeSeries()
            throws Exception {
        Settings s = history("all-historical");
        s.conversions = List.of("USD", "EUR");
        s.quotesInterval = "daily";
        s.quotesCount = 2;
        s.quotesStart = "2024-02-28T08:00:00+08:00";
        String c = category("cat-53", ",\"title\":\"DeFi\""), f = asset(2781, "USD", "");
        String e = exchange(1, ",\"status\":\"active\"");
        String l =
                asset(
                        1,
                        "BTC",
                        ",\"quote\":{\"USD\":{\"price\":0.1234567890},\"EUR\":{\"price\":null}}");
        String a =
                historicalAsset(
                        2,
                        "DUP$",
                        point("2024-02-28T00:00:00.000Z", "1.2300"),
                        point("2024-02-29T00:00:00.000Z", "2.3400"));
        String b = historicalAsset(3, "DUP$");
        String q = historicalAsset(1, "BTC", point("2024-02-29T00:00:00.000Z", "3.4500"));
        List<ObjectNode> steps =
                List.of(
                        list(s, CATEGORIES, 1, c),
                        list(s, CATEGORIES, 2),
                        list(s, LISTING, 1, l),
                        list(s, LISTING, 2),
                        quotes(s, true, "{ \"DUP$\":" + array(a, b) + ",\"BTC\":" + array(q) + "}"),
                        list(s, FIAT, 1, f),
                        list(s, FIAT, 2),
                        list(s, EXCHANGE, 1, e),
                        list(s, EXCHANGE, 2));
        program(s.name, steps);
        success(run(s));
        consumed(s.name, steps.size());
        assertRows(
                s.name,
                List.of(
                        wanted(s, CATEGORIES, "cat-53", null, c),
                        wanted(s, LISTING, "1", "BTC", l),
                        wanted(s, QUOTES, "2", "DUP$", a),
                        wanted(s, QUOTES, "3", "DUP$", b),
                        wanted(s, QUOTES, "1", "BTC", q),
                        wanted(s, FIAT, "2781", "USD", f),
                        wanted(s, EXCHANGE, "1", null, e)));
    }

    @Test
    void readsHistoricalQuotesWithoutAListingDateAndUsesTheSuppliedEndAnchor() throws Exception {
        Settings s = history("history-without-listing", QUOTES);
        s.file = "/coinmarketcap-historical-quotes.conf";
        String q = historicalAsset(1, "BTC", point("2024-02-29T23:55:00Z", "2.50"));
        program(s.name, List.of(quotes(s, false, "{\"DUP$\":[],\"BTC\":" + array(q) + "}")));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(wanted(s, QUOTES, "1", "BTC", q)));
    }

    @Test
    void advancesByActualRowsAfterShortResponsesAndIgnoresChangingStatusTelemetry()
            throws Exception {
        Settings s = new Settings("short-offset", CATEGORIES);
        s.pageSize = 3;
        String a = category("a", ""), b = category("b", ""), c = category("c", "");
        program(
                s.name,
                List.of(
                        list(s, CATEGORIES, 1, a)
                                .put(
                                        "response",
                                        envelope(
                                                array(a),
                                                "\"0\"",
                                                ",\"total_count\":5000,\"credit_count\":10")),
                        list(s, CATEGORIES, 2, b, c)
                                .put(
                                        "response",
                                        envelope(
                                                array(b, c),
                                                "0",
                                                ",\"total_count\":9000,\"credit_count\":3")),
                        list(s, CATEGORIES, 4)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        wanted(s, CATEGORIES, "a", null, a),
                        wanted(s, CATEGORIES, "b", null, b),
                        wanted(s, CATEGORIES, "c", null, c)));
    }

    @Test
    void scansOneHundredAndOneListingsAtTheConnectorLimitForLatestListings() throws Exception {
        Settings s = new Settings("latest-limit", LISTING, FIAT);
        s.pageSize = 5000;
        List<String> rows = new ArrayList<>();
        List<JsonNode> expected = new ArrayList<>();
        for (int i = 1; i <= 101; ++i) {
            String raw = asset(i, "ASSET" + i, ",\"quote\":[]");
            rows.add(raw);
            expected.add(wanted(s, LISTING, Integer.toString(i), "ASSET" + i, raw));
        }
        program(
                s.name,
                List.of(
                        list(s, LISTING, 1, rows.subList(0, 100).toArray(new String[0])),
                        list(s, LISTING, 101, rows.get(100)),
                        list(s, LISTING, 102),
                        list(s, FIAT, 1)));
        success(run(s));
        consumed(s.name, 4);
        assertRows(s.name, expected);
    }

    @Test
    void acceptsMetadataOnlySelectionsWithoutSymbolsAcrossBothModes() throws Exception {
        Settings s = new Settings("metadata-historical", FIAT, EXCHANGE);
        s.dataType = "historical";
        String f = asset(2781, "USD", ",\"sign\":\"$\"");
        program(s.name, List.of(list(s, FIAT, 1, f), list(s, FIAT, 2), list(s, EXCHANGE, 1)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(wanted(s, FIAT, "2781", "USD", f)));
    }

    @Test
    void rejectsRawLegacyVersionsAndWrongHistoricalCandidateScopes() throws Exception {
        Settings latest = new Settings("wrong-latest-shape", QUOTES);
        latest.symbols = List.of("BTC");
        fails(
                latest,
                List.of(quotes(latest, false, "{\"BTC\":" + array(asset(1, "BTC", "")) + "}")),
                "native data array");
        Settings old = history("wrong-history-shape", QUOTES);
        old.symbols = List.of("BTC");
        fails(
                old,
                List.of(quotes(old, true, "{\"BTC\":" + historicalAsset(1, "BTC") + "}")),
                "candidate array");
        Settings wrong = history("wrong-history-symbol", QUOTES);
        wrong.symbols = List.of("BTC");
        fails(
                wrong,
                List.of(quotes(wrong, true, "{\"BTC\":" + array(historicalAsset(1, "ETH")) + "}")),
                "historical quote symbol");
        Settings missing = history("history-missing-symbol", QUOTES);
        fails(missing, List.of(quotes(missing, true, "{\"BTC\":[]}")), "requested symbol missing");
        Settings latestMissing = new Settings("latest-missing-symbol", QUOTES);
        latestMissing.symbols = List.of("BTC", "ETH");
        fails(
                latestMissing,
                List.of(quotes(latestMissing, false, array(asset(1, "BTC", "")))),
                "requested symbol missing");
    }

    @Test
    void rejectsVersionSpecificConversionShapesAndOversizedHistoricalSeries() throws Exception {
        Settings latest = new Settings("legacy-listing-currencies", LISTING);
        fails(
                latest,
                List.of(list(latest, LISTING, 1, asset(1, "BTC", ",\"quote\":{\"USD\":{}}"))),
                "operation version");
        Settings historical = history("wrong-historical-listing-currencies", LISTING);
        fails(
                historical,
                List.of(list(historical, LISTING, 1, asset(1, "BTC", ",\"quote\":[]"))),
                "operation version");
        Settings overfull = history("history-over-count", QUOTES);
        overfull.symbols = List.of("BTC");
        overfull.quotesCount = 1;
        String data =
                "{\"BTC\":"
                        + array(
                                historicalAsset(
                                        1,
                                        "BTC",
                                        point("2024-02-28T00:00:00Z", "1"),
                                        point("2024-02-29T00:00:00Z", "2")))
                        + "}";
        fails(overfull, List.of(quotes(overfull, true, data)), "historical quote observations");
    }

    @Test
    void checksProviderStatusOnEverySuccessResponseAndSanitizesDiagnostics() throws Exception {
        for (String code :
                List.of("42", "\"1007\"", "null", "0.0", "\"private-provider-message\"")) {
            Settings s = new Settings("business-" + Math.abs(code.hashCode()), CATEGORIES);
            s.retries = 3;
            ObjectNode step =
                    list(s, CATEGORIES, 1)
                            .put(
                                    "response",
                                    envelope(
                                            array(category("valid", "")),
                                            code,
                                            ",\"error_message\":\"private-provider-message\""));
            fails(s, List.of(step), "status.error_code");
            assertRows(s.name, List.of());
        }
        Settings missing = new Settings("missing-status", CATEGORIES);
        fails(
                missing,
                List.of(list(missing, CATEGORIES, 1).put("response", "{\"data\":[]}")),
                "status.error_code");
    }

    @Test
    void rejectsMalformedRecordsAndBoundsPageSizeWithoutSilentlyDroppingRows() throws Exception {
        Settings invalidCategory = new Settings("invalid-category", CATEGORIES);
        fails(
                invalidCategory,
                List.of(list(invalidCategory, CATEGORIES, 1, "{\"id\":123}")),
                "invalid id");
        Settings invalidFiat = new Settings("invalid-fiat", FIAT);
        fails(
                invalidFiat,
                List.of(list(invalidFiat, FIAT, 1, "{\"id\":\"2781\"}")),
                "invalid numeric id");
        Settings overfull = new Settings("overfull", EXCHANGE);
        fails(
                overfull,
                List.of(
                        list(
                                overfull,
                                EXCHANGE,
                                1,
                                exchange(1, ""),
                                exchange(2, ""),
                                exchange(3, ""))),
                "response exceeds the requested page size");
    }

    @Test
    void rejectsRepeatedNonemptyDataEvenWhenStatusChangesAndEnforcesBudgets() throws Exception {
        String row = category("same-page", "");
        Settings duplicate = new Settings("repeated-page", CATEGORIES);
        fails(
                duplicate,
                List.of(
                        list(duplicate, CATEGORIES, 1, row),
                        list(duplicate, CATEGORIES, 2)
                                .put("response", envelope(array(row), "0", ",\"elapsed\":125"))),
                "repeated nonempty page");
        Settings limited = new Settings("page-cap", CATEGORIES);
        limited.maxPages = 1;
        fails(limited, List.of(list(limited, CATEGORIES, 1, row)), "max_pages_per_collection");
        Settings budget = new Settings("scan-cap", CATEGORIES, LISTING);
        budget.scanPages = 1;
        fails(budget, List.of(list(budget, CATEGORIES, 1)), "max_pages_per_scan");
    }

    @Test
    void validatesModeOptionsAndScopeBeforeSendingAuthenticatedRequests() throws Exception {
        Settings mode = new Settings("bad-mode", CATEGORIES);
        mode.dataType = "historic";
        fails(mode, List.of(), "data_type");
        fails(new Settings("missing-symbols", QUOTES), List.of(), "symbols");
        Settings duplicate = new Settings("duplicate-symbols", QUOTES);
        duplicate.symbols = List.of("btc", "BTC");
        fails(duplicate, List.of(), "symbols");
        Settings invalid = new Settings("invalid-symbol", QUOTES);
        invalid.symbols = List.of("BTC,ETH");
        fails(invalid, List.of(), "symbols");
        Settings noDate = new Settings("no-snapshot", LISTING);
        noDate.dataType = "historical";
        fails(noDate, List.of(), "snapshot_date");
        Settings date = history("bad-snapshot", LISTING);
        date.snapshotDate = "2025-02-29";
        fails(date, List.of(), "snapshot_date");
        Settings future = history("future-snapshot", LISTING);
        future.snapshotDate = "2999-01-01";
        fails(future, List.of(), "snapshot_date");
        Settings conflict = history("reverse-quotes", QUOTES);
        conflict.quotesStart = "2024-03-02T00:00:00Z";
        fails(conflict, List.of(), "quotes_time_end");
        Settings interval = history("bad-interval", QUOTES);
        interval.quotesInterval = "1m";
        fails(interval, List.of(), "quotes_interval");
        Settings conversion = new Settings("too-many-conversions", LISTING);
        conversion.conversions = List.of("USD", "EUR", "JPY", "GBP");
        fails(conversion, List.of(), "convert_symbols");
        Settings page = new Settings("bad-page-size", FIAT);
        page.pageSize = 5001;
        fails(page, List.of(), "page_size");
    }

    @Test
    void reportsPermanentHttpFailuresAndBoundsRetryAfterAndTransientAttempts() throws Exception {
        for (int status : List.of(400, 401, 403, 404)) {
            Settings s = new Settings("http-" + status, CATEGORIES);
            fails(
                    s,
                    List.of(
                            list(s, CATEGORIES, 1)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        Settings retry = new Settings("retry-after", CATEGORIES);
        retry.retries = 1;
        program(
                retry.name,
                List.of(
                        list(retry, CATEGORIES, 1).put("status", 429).put("Retry-After", "2"),
                        list(retry, CATEGORIES, 1)));
        success(run(retry));
        consumed(retry.name, 2);
        delayAtLeast(retry.name, 2000);
        Settings wait = new Settings("retry-wait", CATEGORIES);
        wait.retries = 1;
        wait.retryDelay = 250;
        fails(
                wait,
                List.of(list(wait, CATEGORIES, 1).put("status", 429).put("Retry-After", "4")),
                "max_retry_delay_ms");
        Settings exhausted = new Settings("retry-exhausted", CATEGORIES);
        exhausted.retries = 1;
        ObjectNode transientStatus = list(exhausted, CATEGORIES, 1).put("status", 503);
        fails(exhausted, List.of(transientStatus, transientStatus), "2 attempts");
    }

    @Test
    void pacesDifferentAuthenticatedCollections() throws Exception {
        Settings s = new Settings("pace", FIAT, EXCHANGE);
        s.interval = 650;
        program(s.name, List.of(list(s, FIAT, 1), list(s, EXCHANGE, 1)));
        success(run(s));
        consumed(s.name, 2);
        delayAtLeast(s.name, 550);
    }

    @Test
    void validatesTlsTrustAndHostnameAndRejectsRedirectsWithoutReusingTheKey() throws Exception {
        Settings ca = new Settings("wrong-ca", CATEGORIES);
        ca.trust = wrongTrust;
        fails(ca, List.of(), "certificate");
        selectIdentity("wrong-name");
        try {
            Settings san = new Settings("wrong-san", CATEGORIES);
            san.trust = wrongNameTrust;
            fails(san, List.of(), "certificate");
        } finally {
            selectIdentity("trusted");
        }
        Settings redirect = new Settings("redirect", CATEGORIES);
        fails(
                redirect,
                List.of(list(redirect, CATEGORIES, 1).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void preservesGzipAndBoundsDecodedAndWireBodiesAndRejectsInvalidUtf8() throws Exception {
        Settings gzip = new Settings("gzip", LISTING);
        String row = asset(1, "BTC", EXTRA);
        program(
                gzip.name,
                List.of(list(gzip, LISTING, 1, row).put("mode", "gzip"), list(gzip, LISTING, 2)));
        success(run(gzip));
        consumed(gzip.name, 2);
        assertRows(gzip.name, List.of(wanted(gzip, LISTING, "1", "BTC", row)));
        for (String mode : List.of("json", "gzip")) {
            Settings tiny = new Settings("body-" + mode, CATEGORIES);
            tiny.bytes = 256;
            fails(
                    tiny,
                    List.of(
                            list(
                                            tiny,
                                            CATEGORIES,
                                            1,
                                            category(
                                                    "1",
                                                    ",\"padding\":\"" + "x".repeat(6000) + "\""))
                                    .put("mode", mode)),
                    "max_response_bytes");
        }
        byte[] malformed = new byte[] {'{', '"', (byte) 0xff, '"', ':', '0', '}'};
        Settings utf8 = new Settings("bad-utf8", CATEGORIES);
        fails(
                utf8,
                List.of(
                        list(utf8, CATEGORIES, 1)
                                .put("bytes", Base64.getEncoder().encodeToString(malformed))),
                "UTF-8");
        Settings trailing = new Settings("extra-json", CATEGORIES);
        fails(trailing, List.of(list(trailing, CATEGORIES, 1).put("response", "{} {}")), "JSON");
    }

    @Test
    void boundsAContinuouslyTricklingMarketResponse() throws Exception {
        Settings s = new Settings("deadline", CATEGORIES);
        s.request = 2000;
        s.operation = 3000;
        fails(s, List.of(list(s, CATEGORIES, 1).put("mode", "trickle")), "CoinMarketCap");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(s.name + ".disconnect"));
        long start = Long.parseLong(engine.lines(s.name + ".started").get(0));
        long end = Long.parseLong(engine.lines(s.name + ".disconnect").get(0));
        assertTrue(end - start < 6000L);
        assertRows(s.name, List.of());
    }

    @Test
    void cancelsARealJobBeforeItsPartialMarketPageCanBePublished() throws Exception {
        Settings s = new Settings("cancel", CATEGORIES);
        program(s.name, List.of(list(s, CATEGORIES, 1).put("mode", "trickle")));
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
    void restoresTheUnfinishedOffsetWithoutRefetchingCommittedRows() throws Exception {
        Settings s = new Settings("offset-savepoint", CATEGORIES);
        String a = category("a", ""), b = category("b", ""), c = category("c", "");
        ObjectNode pending = list(s, CATEGORIES, 3, c);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                list(s, CATEGORIES, 1, a, b),
                                pending.deepCopy().put("mode", "partial")));
        program("offset-restored", List.of(pending, list(s, CATEGORIES, 4)));
        success(engine.restoreJob(s.file, id, s.variables()));
        consumed("offset-restored", 2);
        assertRows(
                s.name,
                List.of(
                        wanted(s, CATEGORIES, "a", null, a),
                        wanted(s, CATEGORIES, "b", null, b),
                        wanted(s, CATEGORIES, "c", null, c)));
    }

    @Test
    void restoresHistoricalQuotesWithoutRepeatingTheCompletedDatedListing() throws Exception {
        Settings s = history("historical-savepoint", LISTING, QUOTES);
        s.symbols = List.of("BTC");
        s.quotesInterval = "24h";
        s.quotesStart = "2024-02-28T23:59:00Z";
        String l = asset(1, "BTC", ",\"quote\":{\"USD\":{\"price\":1.10}}");
        String q = historicalAsset(1, "BTC", point("2024-02-28T23:59:00Z", "1.10"));
        ObjectNode pending = quotes(s, true, "{\"BTC\":" + array(q) + "}");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                list(s, LISTING, 1, l),
                                list(s, LISTING, 2),
                                pending.deepCopy().put("mode", "partial")));
        program("history-restored", List.of(pending));
        success(engine.restoreJob(s.file, id, s.variables()));
        consumed("history-restored", 1);
        assertRows(
                s.name,
                List.of(wanted(s, LISTING, "1", "BTC", l), wanted(s, QUOTES, "1", "BTC", q)));
    }

    @Test
    void restoresATerminalCollectionWithoutRequestsOrDuplicateCommittedRows() throws Exception {
        Settings s = new Settings("terminal-savepoint", CATEGORIES);
        String row = category("final", ",\"name\":\"市场🌏\"");
        List<JsonNode> wanted = List.of(wanted(s, CATEGORIES, "final", null, row));
        program(s.name, List.of(list(s, CATEGORIES, 1, row), list(s, CATEGORIES, 2)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(
                        () -> engine.executeJob("/coinmarketcap-terminal.conf", id, s.variables()));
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
                        () -> engine.restoreJob("/coinmarketcap-terminal.conf", id, s.variables()));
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
    void probesExactRowReplayWithNewTelemetryAndRejectsChangedDataOrStatus() throws Exception {
        List<String> rows = new ArrayList<>();
        for (int i = 1; i <= 33; ++i) {
            rows.add(category("category-" + i, ",\"description\":\"synthetic-response-record\""));
        }
        Settings s = new Settings("packaged", CATEGORIES);
        s.pageSize = 50;
        ObjectNode first = list(s, CATEGORIES, 1, rows.toArray(new String[0]));
        for (String mode : List.of("resume", "changed", "status")) {
            List<String> replay = new ArrayList<>(rows);
            if (mode.equals("changed")) {
                replay.set(0, category("category-1", ",\"description\":\"changed-provider-data\""));
            }
            String name = "reader-" + mode;
            ObjectNode second =
                    list(s, CATEGORIES, 1)
                            .put(
                                    "response",
                                    envelope(
                                            array(replay.toArray(new String[0])),
                                            mode.equals("status") ? "1001" : "\"0\"",
                                            ",\"timestamp\":\"2026-11-28T16:00:00Z\",\"credit_count\":42"));
            List<ObjectNode> steps = new ArrayList<>(List.of(first, second));
            if (mode.equals("resume")) {
                steps.add(list(s, CATEGORIES, 34));
            }
            program(name, steps);
            success(engine.probe(mode));
            consumed(name, steps.size());
        }
        program("reader-zero", List.of());
        success(engine.probe("zero"));
        consumed("reader-zero", 0);
    }

    private static Settings history(String name, String... resources) {
        Settings s = new Settings(name, resources);
        s.dataType = "historical";
        s.file = "/coinmarketcap-historical.conf";
        s.symbols = List.of("DUP$", "BTC");
        return s;
    }

    private static String symbolsAsJson(List<String> values) {
        ArrayNode array = JSON.createArrayNode();
        values.forEach(array::add);
        return array.toString();
    }

    private static String category(String id, String fields) {
        return "{\"id\":\"" + id + "\"" + fields + "}";
    }

    private static String asset(long id, String symbol, String fields) {
        return "{\"id\":" + id + ",\"symbol\":\"" + symbol + "\"" + fields + "}";
    }

    private static String exchange(long id, String fields) {
        return "{\"id\":" + id + fields + "}";
    }

    private static String historicalAsset(long id, String symbol, String... points) {
        return asset(id, symbol, ",\"quotes\":" + array(points));
    }

    private static String point(String timestamp, String price) {
        return "{\"timestamp\":\""
                + timestamp
                + "\",\"quote\":{\"USD\":{\"price\":"
                + price
                + ",\"timestamp\":\""
                + timestamp
                + "\"}}}";
    }

    private static String array(String... rows) {
        return "[" + String.join(",", rows) + "]";
    }

    private static String envelope(String data, String status, String telemetry) {
        return "{\"data\":" + data + ",\"status\":{\"error_code\":" + status + telemetry + "}}";
    }

    private static ObjectNode list(Settings s, String resource, int offset, String... rows) {
        String path;
        String query = "start=" + offset + "&limit=" + s.pageSize;
        switch (resource) {
            case CATEGORIES:
                path = "/v1/cryptocurrency/categories";
                break;
            case LISTING:
                if (s.dataType.equals("historical")) {
                    path = "/v1/cryptocurrency/listings/historical";
                    query += "&date=" + s.snapshotDate;
                } else {
                    path = "/v3/cryptocurrency/listings/latest";
                    query = "start=" + offset + "&limit=" + Math.min(100, s.pageSize);
                }
                query += conversions(s);
                break;
            case FIAT:
                path = "/v1/fiat/map";
                break;
            case EXCHANGE:
                path = "/v1/exchange/map";
                break;
            default:
                throw new IllegalArgumentException("Unexpected fixture list");
        }
        return get(
                path, query, envelope(array(rows), "0", ",\"timestamp\":\"2024-02-29T15:03:00Z\""));
    }

    private static ObjectNode quotes(Settings s, boolean includeStart, String data) {
        String path = "/v3/cryptocurrency/quotes/" + s.dataType;
        String query =
                "symbol="
                        + String.join(",", s.symbols).toUpperCase(Locale.ROOT)
                        + "&skip_invalid=false";
        if (s.dataType.equals("historical")) {
            query +=
                    "&count="
                            + s.quotesCount
                            + "&interval="
                            + s.quotesInterval
                            + "&time_end="
                            + OffsetDateTime.parse(s.quotesEnd).toInstant();
            if (includeStart) {
                query += "&time_start=" + OffsetDateTime.parse(s.quotesStart).toInstant();
            }
        }
        return get(path, query + conversions(s), envelope(data, "0", ""));
    }

    private static String conversions(Settings s) {
        return s.conversions.isEmpty() ? "" : "&convert=" + String.join(",", s.conversions);
    }

    private static JsonNode wanted(
            Settings s, String resource, String id, String symbol, String raw) throws IOException {
        String date =
                resource.equals(LISTING) && s.dataType.equals("historical") ? s.snapshotDate : null;
        return expected(resource, id, symbol, s.dataType, date, raw);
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

    private static ObjectNode get(String path, String query, String json) {
        return JSON.createObjectNode().put("path", path).put("query", query).put("response", json);
    }

    private static JsonNode expected(
            String resource, String id, String symbol, String dataType, String date, String payload)
            throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("id", id)
                        .put("symbol", symbol)
                        .put("data_type", dataType)
                        .put("snapshot_date", date);
        row.set("record", JSON.readTree(payload));
        return row;
    }

    private void assertRows(String name, List<JsonNode> expected) throws Exception {
        Map<JsonNode, Integer> actual = new HashMap<>(), wanted = new HashMap<>();
        for (String line : engine.rows(name)) {
            JsonNode parsed = JSON.readTree(line);
            assertTrue(
                    parsed.isObject() && parsed.size() == 6 && parsed.has("snapshot_date"), line);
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
        assertFalse(output.contains(CoinMarketCapPeer.TOKEN), "data API key leaked");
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
                                CoinMarketCapPeer.PASSWORD,
                                "-keypass",
                                CoinMarketCapPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CoinMarketCapPeer.PASSWORD.toCharArray());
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
     * Synthetic job settings with explicit market queries and transport limits.
     *
     * <p>Each invocation passes a fresh argument array to the real engine container.
     */
    private static final class Settings {
        final String name;
        final String[] resources;
        String trust = CoinMarketCapIT.trust;
        String token = CoinMarketCapPeer.TOKEN;
        int request = 60000;
        int operation = 70000;
        int retries;
        int interval;
        int retryDelay = 60000;
        int bytes = 8388608;
        String file = "/coinmarketcap.conf";
        String dataType = "latest";
        List<String> symbols = List.of();
        List<String> conversions = List.of();
        String snapshotDate = "2024-02-29";
        String quotesStart = "2024-02-28T00:00:00Z";
        String quotesEnd = "2024-03-01T00:00:00Z";
        String quotesInterval = "5m";
        int quotesCount = 10;
        int pageSize = 2;
        int maxPages = 10000;
        int scanPages = 100000;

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
                                    "api.data_type=" + dataType,
                                    "api.symbols=" + symbolsAsJson(symbols),
                                    "api.conversions=" + symbolsAsJson(conversions),
                                    "api.snapshot_date=" + snapshotDate,
                                    "api.quotes_start=" + quotesStart,
                                    "api.quotes_end=" + quotesEnd,
                                    "api.quotes_interval=" + quotesInterval,
                                    "api.quotes_count=" + quotesCount,
                                    "api.page_size=" + pageSize,
                                    "api.max_pages=" + maxPages,
                                    "api.scan_pages=" + scanPages,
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
        private static final String PEER = "/tmp/coinmarketcap-peer";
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
            container.withExtraHost(CoinMarketCapPeer.HOST, "127.0.0.1");
            container.withExtraHost("coinmarketcap-trap.invalid", "127.0.0.1");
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
                stage(container, CoinMarketCapPeer.class);
                stage(container, CoinMarketCapRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java CoinMarketCap fixture", failure);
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
                    CoinMarketCapPeer.class.getName(),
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
                    CoinMarketCapRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/coinmarketcap-" + name;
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
