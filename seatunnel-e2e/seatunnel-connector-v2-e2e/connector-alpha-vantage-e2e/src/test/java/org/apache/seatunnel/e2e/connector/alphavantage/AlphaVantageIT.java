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

package org.apache.seatunnel.e2e.connector.alphavantage;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.seatunnel.SeaTunnelContainer;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.MountableFile;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the source and transactional LocalFile sink in Zeta. A separate Java process serves scripted
 * TLS responses and records the requests made by the source.
 */
@Execution(ExecutionMode.SAME_THREAD)
@Timeout(value = 5, unit = TimeUnit.MINUTES)
class AlphaVantageIT extends TestSuiteBase {
    private static final String ALL = "/vantage-all.conf";
    private static final String ONE = "/vantage-one.conf";
    private static final String RESUME = "/vantage-resume.conf";
    private static final String THROTTLED = "/vantage-throttled.conf";
    private static final String URL =
            "https://" + AlphaVantageFixture.HOST + ":" + AlphaVantageFixture.PORT;
    private static final String DAILY = "TIME_SERIES_DAILY";
    private static final String INTRADAY = "TIME_SERIES_INTRADAY";
    private static final String QUOTE = "GLOBAL_QUOTE";
    private static final String DAILY_ENVELOPE = "Time Series (Daily)";
    private static final String OBSERVATION =
            "{\"1. open\":\"123.4500\",\"4. close\":"
                    + "12345678901234.12345678,\"5. volume\":9223372036854775808,"
                    + "\"nested\":{\"null_value\":null,\"unicode\":\"市场🌏\"}}";
    private static final String QUOTE_BODY =
            "{\"Global Quote\":{\"01. symbol\":\""
                    + AlphaVantageFixture.SYMBOL
                    + "\",\"05. price\":\"135.01000\",\"06. volume\":9223372036854775808,"
                    + "\"07. latest trading day\":\"2026-11-06\",\"09. change\":null}}";
    private static final ObjectMapper JSON = new ObjectMapper();

    @TempDir static Path temp;

    private final ExecutorService tasks = Executors.newCachedThreadPool();
    private Engine engine;
    private Future<Container.ExecResult> server;
    private String active;
    private final List<Command<?>> pendingCommands = new CopyOnWriteArrayList<>();
    private final List<String> jobs = new CopyOnWriteArrayList<>();
    private Command<Container.ExecResult> fixtureInvocation;
    private boolean cleanupUnproven;
    private final ThreadLocal<Boolean> deferredCallerInterrupt =
            ThreadLocal.withInitial(() -> false);

    @BeforeAll
    void start() throws Exception {
        try {
            identities(temp);
            engine = new Engine(this, temp);
            engine.startOwned();
            fixtureInvocation = launch("@fixture", engine::runFixture);
            server = fixtureInvocation.result;
            Awaitility.await().atMost(20, TimeUnit.SECONDS).until(() -> engine.exists("ready"));
        } catch (Exception | AssertionError primary) {
            // Startup still owns partial container/process/executor resources.
            boolean interrupted = Thread.interrupted();
            Throwable failure = closeOwners(primary);
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            rethrow(failure);
        }
    }

    @AfterEach
    void noUnexpectedRequests() throws Exception {
        if (active != null) {
            assertFalse(engine.exists(active + ".invalid"));
        }
    }

    @AfterAll
    void stop() throws Exception {
        boolean interrupted = Thread.interrupted();
        Throwable failure = closeOwners(null);
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        rethrow(failure);
    }

    @Test
    void readsEveryDatedPointAndQuoteWithExactValuesAndScopedParameters() throws Exception {
        String name = "all-resources";
        String[] functions = {
            INTRADAY,
            DAILY,
            "TIME_SERIES_DAILY_ADJUSTED",
            "TIME_SERIES_WEEKLY",
            "TIME_SERIES_WEEKLY_ADJUSTED",
            "TIME_SERIES_MONTHLY",
            "TIME_SERIES_MONTHLY_ADJUSTED"
        };
        String[] envelopes = {
            "Time Series (5min)",
            DAILY_ENVELOPE,
            DAILY_ENVELOPE,
            "Weekly Time Series",
            "Weekly Adjusted Time Series",
            "Monthly Time Series",
            "Monthly Adjusted Time Series"
        };
        List<String> program = new ArrayList<>();
        Map<String, String> expected = new HashMap<>();
        List<String> order = new ArrayList<>();
        for (int i = 0; i < functions.length; i++) {
            String f = functions[i];
            String nameOfResource = f.toLowerCase(Locale.ROOT);
            String newer = i == 0 ? "2026-11-06 10:15:00" : "2026-11-06";
            String older = i == 0 ? "2026-11-03 15:55:00" : "2026-11-03";
            String body =
                    series(envelopes[i], newer, OBSERVATION, older, "{\"4. close\":\"0.0100\"}");
            program.add(
                    step(
                            f,
                            i <= 2 ? "compact" : "",
                            i == 0 ? "5min" : "",
                            i == 0 ? "false" : "",
                            200,
                            "json",
                            "",
                            body));
            expect(
                    expected,
                    order,
                    nameOfResource,
                    "2026-11-03",
                    i == 0 ? older : null,
                    "{\"4. close\":\"0.0100\"}");
            expect(
                    expected,
                    order,
                    nameOfResource,
                    "2026-11-06",
                    i == 0 ? newer : null,
                    OBSERVATION);
        }
        program.add(quoteStep(200, "json", "", QUOTE_BODY));
        expect(
                expected,
                order,
                "quote",
                "2026-11-06",
                null,
                JSON.readTree(QUOTE_BODY).get("Global Quote").toString());
        program(name, program);

        success(run(ALL, settings(name, "quote").withPacing(2000)));
        List<JsonNode> rows = persisted(name);
        Map<String, JsonNode> actual = new HashMap<>();
        Map<String, List<String>> emitted = new HashMap<>();
        for (JsonNode row : rows) {
            String resource = row.path("resource").asText();
            assertEquals(AlphaVantageFixture.SYMBOL, row.path("symbol").asText());
            assertEquals(
                    "quote".equals(resource) ? null : "US/Eastern",
                    row.path("time_zone").asText(null));
            String key =
                    key(resource, row.path("date").asText(), row.path("timestamp").asText(null));
            assertNull(actual.put(key, JSON.readTree(row.path("data").asText())), key);
            emitted.computeIfAbsent(resource, ignored -> new ArrayList<>()).add(key);
        }
        assertEquals(expected.keySet(), actual.keySet());
        for (Map.Entry<String, List<String>> entry : emitted.entrySet()) {
            List<String> expectedOrder = new ArrayList<>();
            for (String key : order) {
                if (key.startsWith(entry.getKey() + "|")) {
                    expectedOrder.add(key);
                }
            }
            assertEquals(expectedOrder, entry.getValue());
        }
        for (String key : expected.keySet()) {
            assertEquals(JSON.readTree(expected.get(key)), actual.get(key), key);
        }
        for (JsonNode row : rows) {
            if (row.path("data").asText().contains("null_value")) {
                assertTrue(row.path("data").asText().contains("12345678901234.12345678"));
                assertTrue(row.path("data").asText().contains("9223372036854775808"));
            }
        }
        List<String> calls = engine.lines(name + ".attempts");
        assertEquals(8, calls.size());
        List<String> expectedFunctions = new ArrayList<>(Arrays.asList(functions));
        expectedFunctions.add(QUOTE);
        long previous = 0;
        for (int i = 0; i < calls.size(); i++) {
            String[] fields = calls.get(i).split("\\t");
            assertEquals(expectedFunctions.get(i), fields[0]);
            long received = Long.parseLong(fields[1]);
            if (i != 0) {
                assertTrue(received - previous >= 1700);
            }
            previous = received;
        }
    }

    @Test
    void sendsFullAndAdjustedOnlyForFunctionsThatSupportThem() throws Exception {
        String[] functions = {INTRADAY, "TIME_SERIES_DAILY_ADJUSTED"};
        String[] envelopes = {"Time Series (30min)", DAILY_ENVELOPE};
        for (int i = 0; i < functions.length; i++) {
            String f = functions[i];
            String resource = f.toLowerCase(Locale.ROOT);
            String dateKey = i == 0 ? "2026-11-06 10:30:00" : "2026-11-06";
            String name = "full-" + i;
            program(
                    name,
                    Collections.singletonList(
                            step(
                                    f,
                                    "full",
                                    i == 0 ? "30min" : "",
                                    i == 0 ? "true" : "",
                                    200,
                                    "json",
                                    "",
                                    series(
                                            envelopes[i],
                                            dateKey,
                                            "{\"5. adjusted close\":\"99.00100\",\"7. dividend amount\":\"0.1000\"}"))));
            Settings config = settings(name, resource);
            config.interval = "30min";
            config.adjusted = true;
            config.size = "full";
            success(run(ONE, config));
            List<JsonNode> rows = persisted(name);
            assertEquals(1, rows.size());
            JsonNode values = JSON.readTree(rows.get(0).path("data").asText());
            assertEquals("99.00100", values.path("5. adjusted close").asText());
            assertEquals("0.1000", values.path("7. dividend amount").asText());
            assertEquals(Collections.singletonList(f), functions(name));
        }
    }

    @Test
    void completesExplicitEmptySeriesAndQuote() throws Exception {
        String name = "empty";
        program(
                name,
                Arrays.asList(
                        dailyStep(200, "json", "", series(DAILY_ENVELOPE)),
                        quoteStep(200, "json", "", "{\"Global Quote\":{}}")));
        success(run(RESUME, settings(name, "quote")));
        assertTrue(persisted(name).isEmpty());
        assertEquals(Arrays.asList(DAILY, QUOTE), functions(name));
    }

    @Test
    void rejectsMalformedWrongSymbolDuplicateAndOverLimitSeries() throws Exception {
        String name = "shape";
        program(
                name,
                Collections.singletonList(
                        dailyStep(200, "json", "", "{\"Time Series (Daily)\":[] }")));
        failure(
                run(ONE, settings(name, "time_series_daily")),
                "expected a Time Series (Daily) object");
        assertTrue(persisted(name).isEmpty());

        name = "symbol";
        String badSymbol =
                series(DAILY_ENVELOPE, "2026-11-06", OBSERVATION)
                        .replace(AlphaVantageFixture.SYMBOL, "ANOTHER");
        program(name, Collections.singletonList(dailyStep(200, "json", "", badSymbol)));
        failure(run(ONE, settings(name, "time_series_daily")), "response symbol differs");

        name = "wrong-date";
        program(
                name,
                Collections.singletonList(
                        dailyStep(
                                200,
                                "json",
                                "",
                                series(DAILY_ENVELOPE, "2026-11-31", OBSERVATION))));
        failure(run(ONE, settings(name, "time_series_daily")), "invalid trading date");

        name = "duplicate";
        program(
                name,
                Collections.singletonList(
                        dailyStep(
                                200,
                                "json",
                                "",
                                series(DAILY_ENVELOPE, "2026-11-06", "{\"x\":1,\"x\":2}"))));
        failure(
                run(ONE, settings(name, "time_series_daily")),
                "invalid, incomplete or unreadable JSON response");

        name = "records";
        program(
                name,
                Collections.singletonList(
                        dailyStep(
                                200,
                                "json",
                                "",
                                series(
                                        DAILY_ENVELOPE,
                                        "2026-11-06",
                                        OBSERVATION,
                                        "2026-11-03",
                                        OBSERVATION))));
        Settings config = settings(name, "time_series_daily");
        config.records = 1;
        failure(run(ONE, config), "exceeds max_records");
        assertEquals(1, functions(name).size());
    }

    @Test
    void rejectsProviderErrorsAndEntitlementResponsesWithoutLeakingDetails() throws Exception {
        String name = "provider-error";
        program(
                name,
                Collections.singletonList(
                        quoteStep(
                                200,
                                "json",
                                "",
                                "{\"Error Message\":\"private-provider-message "
                                        + AlphaVantageFixture.TOKEN
                                        + "\"}")));
        failure(run(ONE, settings(name, "quote")), "provider rejected the query");
        assertEquals(1, functions(name).size());
        assertTrue(persisted(name).isEmpty());

        name = "premium";
        program(
                name,
                Collections.singletonList(
                        quoteStep(
                                200,
                                "json",
                                "",
                                "{\"Information\":\"This is a premium endpoint with private-provider-message\"}")));
        failure(run(ONE, settings(name, "quote")), "subscription or entitlement requirement");
        assertEquals(1, functions(name).size());

        name = "unknown-information";
        program(
                name,
                Collections.singletonList(
                        quoteStep(
                                200,
                                "json",
                                "",
                                "{\"Information\":\"The supplied key is invalid\"}")));
        failure(run(ONE, settings(name, "quote")), "provider returned information without data");
        assertEquals(1, functions(name).size());

        for (int status : new int[] {401, 403}) {
            name = "auth-" + status;
            program(
                    name,
                    Collections.singletonList(
                            quoteStep(
                                    status,
                                    "json",
                                    "",
                                    "{\"error\":\"private-provider-message\"}")));
            failure(run(ONE, settings(name, "quote")), "HTTP " + status);
            assertEquals(1, functions(name).size());
        }
    }

    @Test
    void retriesProviderNoteInformationAndTemporaryHttpStatusesWithinOneBudget() throws Exception {
        String name = "retry-note";
        program(
                name,
                Arrays.asList(
                        quoteStep(200, "json", "", "{\"Note\":\"API call frequency exceeded\"}"),
                        quoteStep(429, "json", "1", ""),
                        quoteStep(503, "json", "date+2", ""),
                        quoteStep(200, "json", "", QUOTE_BODY)));
        Settings config = settings(name, "quote");
        config.attempts = 4;
        success(run(ONE, config));
        List<String> calls = engine.lines(name + ".attempts");
        assertEquals(4, calls.size());
        long unavailable = Long.parseLong(calls.get(2).split("\\t")[1]);
        long recovered = Long.parseLong(calls.get(3).split("\\t")[1]);
        assertTrue(recovered - unavailable > 1000);
        assertEquals(1, persisted(name).size());

        name = "retry-information";
        program(
                name,
                Collections.singletonList(
                        quoteStep(
                                200,
                                "json",
                                "",
                                "{\"Information\":\"API rate limit of one request per second exceeded\"}")));
        config = settings(name, "quote");
        config.attempts = 2;
        failure(run(ONE, config), "retry limit reached after provider rate limit");
        assertEquals(2, functions(name).size());

        name = "long-retry";
        program(name, Collections.singletonList(quoteStep(429, "json", "90", "")));
        config = settings(name, "quote");
        config.deadline = 7000;
        failure(run(ONE, config), "pacing or retry delay exceeds request deadline");
        assertEquals(1, functions(name).size());
    }

    @Test
    void sharesAttemptBudgetAcrossResourcesAndStopsOnExplicitDailyQuota() throws Exception {
        String name = "reader-budget";
        program(
                name,
                Arrays.asList(
                        dailyStep(503, "json", "", ""),
                        dailyStep(
                                200,
                                "json",
                                "",
                                series(DAILY_ENVELOPE, "2026-11-06", OBSERVATION))));
        Settings limited = settings(name, "quote");
        limited.requests = 2;
        failure(run(RESUME, limited), "request budget exhausted (max_requests)");
        assertEquals(Arrays.asList(DAILY, DAILY), functions(name));

        name = "daily-information";
        program(
                name,
                Collections.singletonList(
                        quoteStep(
                                200,
                                "json",
                                "",
                                "{\"Information\":\"API rate limit of 25 requests per day reached\"}")));
        failure(run(ONE, settings(name, "quote")), "provider daily request quota reached");
        assertEquals(Collections.singletonList(QUOTE), functions(name));
        assertTrue(persisted(name).isEmpty());

        name = "daily-note";
        program(
                name,
                Collections.singletonList(
                        quoteStep(
                                200,
                                "json",
                                "",
                                "{\"Note\":\"Daily quota reached. Please subscribe for more calls.\"}")));
        failure(run(ONE, settings(name, "quote")), "provider daily request quota reached");
        assertEquals(Collections.singletonList(QUOTE), functions(name));
    }

    @Test
    void refusesRedirectsUntrustedCertificatesAndSpoofedOrigins() throws Exception {
        String name = "redirect";
        program(name, Collections.singletonList(quoteStep(302, "redirect", "", "")));
        failure(run(ONE, settings(name, "quote")), "HTTP 302");
        assertEquals(1, functions(name).size());

        name = "untrusted";
        program(name, Collections.singletonList(quoteStep(200, "json", "", QUOTE_BODY)));
        Settings config = settings(name, "quote");
        config.url =
                "https://" + AlphaVantageFixture.HOST + ":" + AlphaVantageFixture.UNTRUSTED_PORT;
        failure(run(ONE, config), "HTTPS or TLS exchange failed");
        assertTrue(functions(name).isEmpty());

        name = "origin";
        program(name, Collections.singletonList(quoteStep(200, "json", "", QUOTE_BODY)));
        config = settings(name, "quote");
        config.url = "https://www.alphavantage.co.foreign.invalid";
        failure(run(ONE, config), "api_url must be the HTTPS origin");
        assertTrue(functions(name).isEmpty());
    }

    @Test
    void enforcesBothWireAndDecodedBodyLimitsAndAcceptsValidGzip() throws Exception {
        String name = "gzip-ok";
        program(name, Collections.singletonList(quoteStep(200, "gzip", "", QUOTE_BODY)));
        Settings config = settings(name, "quote");
        config.bytes = 1024;
        success(run(ONE, config));
        assertEquals(
                "135.01000",
                JSON.readTree(persisted(name).get(0).path("data").asText())
                        .path("05. price")
                        .asText());

        String large = QUOTE_BODY.replace("\"135.01000\"", "\"" + "z".repeat(3000) + "\"");
        for (String encoding : new String[] {"gzip", "json"}) {
            name = "large-" + encoding;
            program(name, Collections.singletonList(quoteStep(200, encoding, "", large)));
            config = settings(name, "quote");
            config.bytes = 1024;
            failure(run(ONE, config), "exceeds max_response_bytes");
            assertEquals(1, functions(name).size());
            assertTrue(persisted(name).isEmpty());
        }
    }

    @Test
    void totalDeadlineClosesASlowFlowBelowTheReadIdleTimeout() throws Exception {
        String name = "deadline";
        program(name, Collections.singletonList(quoteStep(200, "trickle", "", "")));
        Settings config = settings(name, "quote");
        config.deadline = 2000;
        failure(run(ONE, config), "request deadline exceeded");
        Awaitility.await()
                .atMost(15, TimeUnit.SECONDS)
                .until(() -> engine.exists(name + ".disconnect"));
        assertEquals(1, functions(name).size());
    }

    @Test
    void engineCancellationClosesAnActiveHttpsRequest() throws Exception {
        String name = "cancel";
        program(name, Collections.singletonList(quoteStep(200, "trickle", "", "")));
        Settings config = settings(name, "quote");
        config.deadline = 120000;
        String id = id();
        try (JobScope ignored = new JobScope(id)) {
            Future<Container.ExecResult> running =
                    launch(id, () -> engine.executeJob(ONE, id, config.variables())).result;
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> functions(name).size() == 1);
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            awaitExit(running);
            Awaitility.await()
                    .atMost(20, TimeUnit.SECONDS)
                    .until(() -> engine.exists(name + ".disconnect"));
            assertEquals(1, functions(name).size());
        }
    }

    @Test
    void savesWhileQuoteIsHeldRestoresTheExactScopeAndKeepsDailyRows() throws Exception {
        String name = "restore";
        program(
                name,
                Arrays.asList(
                        dailyStep(
                                200, "json", "", series(DAILY_ENVELOPE, "2026-11-03", OBSERVATION)),
                        quoteStep(200, "hold", "", QUOTE_BODY),
                        quoteStep(200, "json", "", QUOTE_BODY)));
        Settings config = settings(name, "quote");
        config.deadline = 120000;
        String id = id();
        try (JobScope ignored = new JobScope(id)) {
            Future<Container.ExecResult> running =
                    launch(id, () -> engine.executeJob(RESUME, id, config.variables())).result;
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> functions(name).size() == 2);
            long checkpoints = engine.getCompletedCheckpointCount(id);
            Awaitility.await()
                    .atMost(25, TimeUnit.SECONDS)
                    .until(() -> engine.getCompletedCheckpointCount(id) > checkpoints);
            success(engine.savepointJob(id));
            running.get(35, TimeUnit.SECONDS);
            awaitExit(running);
            engine.touch(name + ".release");

            Settings wrong = settings("wrong-restore", "quote");
            wrong.interval = "30min";
            failure(
                    engine.restoreJob(RESUME, id, wrong.variables()),
                    "query configuration changed during restore");
            assertEquals(Arrays.asList(DAILY, QUOTE), functions(name));
            success(engine.restoreJob(RESUME, id, config.variables()));
            assertEquals(Arrays.asList(DAILY, QUOTE, QUOTE), functions(name));
            List<JsonNode> rows = persisted(name);
            assertEquals(2, rows.size());
            Map<String, JsonNode> byResource = new HashMap<>();
            for (JsonNode row : rows) {
                byResource.put(row.path("resource").asText(), row);
            }
            assertEquals("2026-11-03", byResource.get("time_series_daily").path("date").asText());
            assertEquals(
                    "135.01000",
                    JSON.readTree(byResource.get("quote").path("data").asText())
                            .path("05. price")
                            .asText());
        }
    }

    /**
     * Two independent partial-response families establish stored ordinary checkpoints before one
     * same-ID savepoint restore each; the negative tail never needs to reach the sink.
     */
    @Test
    void checkpointsDecodedObservationsAndRejectsAnExactTailChange() throws Exception {
        for (boolean changed : Arrays.asList(false, true)) {
            String name = changed ? "decoded-changed" : "decoded-stable";
            String original = observations(changed ? "\\uD800" : "stable");
            String restored = observations(changed ? "\\uD801" : "stable");
            program(
                    name,
                    Arrays.asList(
                            dailyStep(200, "json", "", original),
                            dailyStep(200, "json", "", restored)));
            Settings config = settings(name, "time_series_daily");
            String job = id();
            try (JobScope ignored = new JobScope(job)) {
                Command<Container.ExecResult> running =
                        launch(
                                job,
                                () ->
                                        engine.executeJob(
                                                THROTTLED, job, config.throttledVariables(1)));
                Awaitility.await()
                        .atMost(40, TimeUnit.SECONDS)
                        .until(() -> !persisted(name).isEmpty());
                long baseline = awaitOrdinary(name, job, -1);
                long first = awaitOrdinary(name, job, baseline);
                awaitOrdinary(name, job, first);
                success(engine.savepointJob(job));
                success(waitResult(running, 35));
                assertTrue(
                        running.exited.await(5, TimeUnit.SECONDS),
                        "Initial CLI invocation did not exit");
                Awaitility.await()
                        .atMost(30, TimeUnit.SECONDS)
                        .until(() -> "SAVEPOINT_DONE".equals(engine.getJobStatus(job)));
                List<JsonNode> prefix = persisted(name);
                assertTrue(prefix.size() > 0 && prefix.size() < 20);
                assertEquals(Collections.singletonList(DAILY), functions(name));
                if (changed) {
                    failure(
                            engine.restoreJob(THROTTLED, job, config.throttledVariables(100000)),
                            "response changed since the checkpoint");
                    assertEquals(sortedReceipts(prefix), sortedReceipts(persisted(name)));
                } else {
                    success(engine.restoreJob(THROTTLED, job, config.throttledVariables(100000)));
                    Awaitility.await()
                            .atMost(30, TimeUnit.SECONDS)
                            .until(() -> "FINISHED".equals(engine.getJobStatus(job)));
                    List<JsonNode> rows = persisted(name);
                    assertEquals(64, rows.size());
                    Map<String, JsonNode> byDate = new HashMap<>();
                    for (JsonNode row : rows) {
                        assertEquals("time_series_daily", row.path("resource").asText());
                        assertEquals(AlphaVantageFixture.SYMBOL, row.path("symbol").asText());
                        assertEquals("US/Eastern", row.path("time_zone").asText());
                        assertNull(row.path("timestamp").textValue());
                        assertNull(
                                byDate.put(
                                        row.path("date").asText(),
                                        JSON.readTree(row.path("data").asText())));
                    }
                    JsonNode expected = JSON.readTree(original).get(DAILY_ENVELOPE);
                    assertEquals(expected.size(), byDate.size());
                    for (Iterator<Map.Entry<String, JsonNode>> fields = expected.fields();
                            fields.hasNext(); ) {
                        Map.Entry<String, JsonNode> entry = fields.next();
                        assertEquals(entry.getValue(), byDate.get(entry.getKey()));
                    }
                }
                assertEquals(Arrays.asList(DAILY, DAILY), functions(name));
            }
        }
    }

    /**
     * Modest real TLS responses retain native BOM/value semantics; an otherwise valid malformed
     * UTF-8 value is rejected before any final receipt is published.
     */
    @Test
    void preservesBomPayloadsAndRejectsOtherwiseValidMalformedUtf8() throws Exception {
        String body = series(DAILY_ENVELOPE, "2026-11-03", OBSERVATION);
        for (String mode : Arrays.asList("utf8-bom", "utf16-bom")) {
            String name = "compatible-" + mode;
            program(name, Collections.singletonList(dailyStep(200, mode, "", body)));
            success(run(ONE, settings(name, "time_series_daily")));
            List<JsonNode> rows = persisted(name);
            assertEquals(1, rows.size());
            assertEquals(
                    JSON.readTree(OBSERVATION), JSON.readTree(rows.get(0).path("data").asText()));
            assertTrue(rows.get(0).path("data").asText().contains("12345678901234.12345678"));
            assertEquals(Collections.singletonList(DAILY), functions(name));
        }
        String name = "compatible-invalid-utf8";
        program(name, Collections.singletonList(dailyStep(200, "invalid-utf8", "", body)));
        failure(
                run(ONE, settings(name, "time_series_daily")),
                "invalid, incomplete or unreadable JSON response");
        assertTrue(persisted(name).isEmpty());
        assertEquals(Collections.singletonList(DAILY), functions(name));
    }

    private Container.ExecResult run(String conf, Settings config) throws Exception {
        String job = id();
        // A normally returned deadline probe must observe peer closure before any test release.
        try (JobScope ignored = new JobScope(false, job)) {
            return waitResult(
                    launch(job, () -> engine.executeJob(conf, job, config.variables())), 150);
        }
    }

    private void program(String name, List<String> steps) throws Exception {
        ensureQuiescent();
        if (active != null) {
            assertFalse(engine.exists(active + ".invalid"));
        }
        List<String> program = new ArrayList<>();
        program.add(name);
        program.addAll(steps);
        Path source = temp.resolve(name + ".tsv");
        Files.write(source, program, StandardCharsets.UTF_8);
        engine.install(source, "active.tsv");
        active = name;
    }

    private List<String> functions(String name) throws Exception {
        List<String> functions = new ArrayList<>();
        for (String line : engine.lines(name + ".attempts")) {
            functions.add(line.split("\\t", -1)[0]);
        }
        return functions;
    }

    private List<JsonNode> persisted(String name) throws Exception {
        List<JsonNode> rows = new ArrayList<>();
        for (String line : engine.rows(name)) {
            rows.add(JSON.readTree(line));
        }
        return rows;
    }

    private static String dailyStep(int status, String mode, String retry, String data) {
        return step(DAILY, "compact", "", "", status, mode, retry, data);
    }

    private static String quoteStep(int status, String mode, String retry, String data) {
        return step(QUOTE, "", "", "", status, mode, retry, data);
    }

    private static String step(
            String function,
            String size,
            String interval,
            String adjusted,
            int status,
            String mode,
            String retry,
            String payload) {
        String body = Base64.getEncoder().encodeToString(payload.getBytes(StandardCharsets.UTF_8));
        return String.join(
                "\t",
                function,
                size,
                interval,
                adjusted,
                Integer.toString(status),
                mode,
                retry,
                body);
    }

    private static String series(String envelope, String... entries) {
        StringBuilder body =
                new StringBuilder("{\"Meta Data\":{\"2. Symbol\":\"")
                        .append(AlphaVantageFixture.SYMBOL)
                        .append("\",\"5. Time Zone\":\"US/Eastern\"},\"")
                        .append(envelope)
                        .append("\":{");
        for (int i = 0; i < entries.length; i += 2) {
            if (i > 0) {
                body.append(',');
            }
            body.append('"').append(entries[i]).append("\":").append(entries[i + 1]);
        }
        return body.append("}}").toString();
    }

    private static void expect(
            Map<String, String> expected,
            List<String> order,
            String resource,
            String date,
            String timestamp,
            String data) {
        String key = key(resource, date, timestamp);
        expected.put(key, data);
        order.add(key);
    }

    private static String key(String resource, String date, String timestamp) {
        return String.join("|", resource, date, timestamp == null ? "" : timestamp);
    }

    private static Settings settings(String name, String resource) {
        return new Settings(name, resource);
    }

    private static String id() {
        return Long.toString(
                ThreadLocalRandom.current().nextLong(1_000_000_000_000L, 9_000_000_000_000L));
    }

    private static String output(Container.ExecResult result) {
        return result.getStdout() + result.getStderr();
    }

    private static void success(Container.ExecResult result) {
        assertEquals(0, result.getExitCode(), () -> output(result));
    }

    private static void failure(Container.ExecResult result, String reason) {
        assertNotEquals(0, result.getExitCode(), () -> output(result));
        assertTrue(output(result).contains(reason), () -> output(result));
        assertFalse(output(result).contains(AlphaVantageFixture.TOKEN));
        assertFalse(output(result).contains("vantage-fixture-key%25%26%2B"));
        assertFalse(output(result).contains("private-provider-message"));
    }

    private static void identities(Path root) throws Exception {
        KeyStore trusted = keytool(root, "trusted");
        keytool(root, "untrusted");
        KeyStore trust = KeyStore.getInstance("JKS");
        trust.load(null, null);
        trust.setCertificateEntry("fixture", trusted.getCertificate("fixture"));
        try (OutputStream sink = Files.newOutputStream(root.resolve("trust.jks"))) {
            trust.store(sink, AlphaVantageFixture.PASSWORD.toCharArray());
        }
    }

    private static KeyStore keytool(Path root, String name) throws Exception {
        Path output = root.resolve(name + ".p12");
        String password = AlphaVantageFixture.PASSWORD;
        Process child =
                new ProcessBuilder(
                                Paths.get(System.getProperty("java.home"), "bin", "keytool")
                                        .toString(),
                                "-genkeypair",
                                "-alias",
                                "fixture",
                                "-keyalg",
                                "RSA",
                                "-keysize",
                                "2048",
                                "-dname",
                                "CN=" + AlphaVantageFixture.HOST,
                                "-validity",
                                "3",
                                "-ext",
                                "SAN=dns:" + AlphaVantageFixture.HOST,
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                output.toString(),
                                "-storepass",
                                password,
                                "-keypass",
                                password,
                                "-noprompt")
                        .redirectErrorStream(true)
                        .redirectOutput(root.resolve(name + ".keytool.log").toFile())
                        .start();
        try {
            if (!child.waitFor(30, TimeUnit.SECONDS) || child.exitValue() != 0) {
                throw new IOException("The HTTPS fixture could not create a TLS identity");
            }
        } catch (Exception | AssertionError primary) {
            try {
                child.destroyForcibly();
                if (!child.waitFor(5, TimeUnit.SECONDS)) {
                    primary.addSuppressed(new IOException("TLS identity process did not exit"));
                }
            } catch (Exception | AssertionError cleanup) {
                primary.addSuppressed(cleanup);
            }
            // The startup owner restores suppressed interruption after its remaining closers.
            throw primary;
        }
        KeyStore key = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(output)) {
            key.load(in, password.toCharArray());
        }
        return key;
    }

    /**
     * Owns a native invocation's result and actual callable exit separately, including cancellation
     * before executor admission. Future cancellation alone is never used as settlement evidence.
     */
    private static final class Command<T> implements Runnable {
        private final String job;
        private final Callable<T> action;
        private final CompletableFuture<T> result = new CompletableFuture<>();
        private final CountDownLatch exited = new CountDownLatch(1);
        private volatile Thread executing;
        private volatile boolean cancelled;

        private Command(String job, Callable<T> action) {
            this.job = job;
            this.action = action;
        }

        /**
         * Publishes the executing thread before checking sticky cancellation and signals actual
         * exit only after the native callable has returned or recorded its exceptional result.
         */
        @Override
        public void run() {
            executing = Thread.currentThread();
            try {
                if (cancelled) {
                    throw new InterruptedException("Owned command cancelled before start");
                }
                result.complete(action.call());
            } catch (Exception | AssertionError error) {
                result.completeExceptionally(error);
            } finally {
                executing = null;
                exited.countDown();
            }
        }

        private void neverStarted() {
            cancelled = true;
            result.completeExceptionally(new IllegalStateException("Owned command never started"));
            exited.countDown();
        }

        private void cancel() {
            cancelled = true;
            Thread thread = executing;
            if (thread != null) {
                thread.interrupt();
            }
        }
    }

    /**
     * Stops every owned job and settles each associated invocation before the fixture can change.
     * The sole try resource restores interruption only after its complete cleanup has finished.
     */
    private final class JobScope implements AutoCloseable {
        private final List<String> ids;
        private final boolean releaseGates;

        private JobScope(String... ids) {
            this(true, ids);
        }

        private JobScope(boolean releaseGates, String... ids) {
            this.ids = Arrays.asList(ids);
            this.releaseGates = releaseGates;
            jobs.addAll(this.ids);
        }

        /**
         * Settles every job and callback owned by this sole test resource before signaling any
         * caller interruption; AfterAll uses the raw cleanup aggregate until its final joins.
         */
        @Override
        public void close() throws Exception {
            boolean interrupted = Thread.interrupted();
            Throwable failure = cleanupJobs(ids, releaseGates);
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            rethrow(failure);
        }
    }

    /**
     * Registers ownership before executor admission so a late native invocation cannot escape
     * cleanup.
     */
    private <T> Command<T> launch(String job, Callable<T> action) {
        if (cleanupUnproven && !job.equals("@control")) {
            throw new IllegalStateException("Previous Alpha Vantage cleanup was not proven");
        }
        Command<T> command = new Command<>(job, action);
        pendingCommands.add(command);
        try {
            tasks.execute(command);
        } catch (RuntimeException error) {
            command.result.completeExceptionally(error);
            command.exited.countDown();
            throw error;
        }
        return command;
    }

    /**
     * Bounds result observation without confusing a background interruption with caller signaling.
     * The enclosing owner must still settle actual invocation exit after a timeout or failure.
     */
    private static <T> T waitResult(Command<T> command, int seconds)
            throws IOException, InterruptedException {
        try {
            return command.result.get(seconds, TimeUnit.SECONDS);
        } catch (TimeoutException error) {
            command.cancel();
            throw new IOException("Owned Alpha Vantage command exceeded its wait budget", error);
        } catch (ExecutionException error) {
            Throwable cause = error.getCause();
            if (cause instanceof AssertionError) {
                throw (AssertionError) cause;
            }
            if (cause instanceof IOException) {
                throw (IOException) cause;
            }
            // A worker's InterruptedException is not an interruption of this waiting thread.
            throw new IOException("Owned Alpha Vantage command failed", error);
        }
    }

    /**
     * Confirms actual invocation exit before an existing cancellation or savepoint flow proceeds.
     * The original finite result waits remain, and exceptional results are still observed.
     */
    private void awaitExit(Future<?> result) throws Exception {
        for (Command<?> command : pendingCommands) {
            if (command.result == result) {
                assertTrue(
                        command.exited.await(5, TimeUnit.SECONDS),
                        "Owned CLI invocation did not exit");
                result.get(1, TimeUnit.SECONDS);
                return;
            }
        }
        throw new AssertionError("Missing owned CLI invocation");
    }

    /** Rejects shared fixture replacement after any unsettled command or sticky cleanup failure. */
    private void ensureQuiescent() {
        if (cleanupUnproven
                || pendingCommands.stream().anyMatch(command -> command != fixtureInvocation)) {
            throw new IllegalStateException("Refusing fixture reset before command settlement");
        }
    }

    /**
     * Attempts every stop, exit and result observation, then checks admission again after exit.
     * Exceptional results remain visible even when a prior stop or exit wait already failed.
     */
    private Throwable cleanupJobs(List<String> ids, boolean releaseGates) {
        Throwable failure = null;
        List<Command<?>> owned = new ArrayList<>();
        for (Command<?> command : pendingCommands) {
            if (ids.contains(command.job) || "@control".equals(command.job)) {
                owned.add(command);
            }
        }
        if (active != null
                && !owned.isEmpty()
                && (releaseGates || owned.stream().anyMatch(command -> !command.result.isDone()))) {
            try {
                engine.touch(active + ".release");
            } catch (Exception | AssertionError error) {
                failure = append(failure, error);
            }
        }
        for (String job : ids) {
            try {
                engine.ensureStopped(job);
            } catch (Exception | AssertionError error) {
                failure = append(failure, error);
            }
        }
        for (Command<?> command : owned) {
            if (command.exited.getCount() != 0) {
                command.cancel();
            }
            failure = settle(command, 30, failure);
        }
        for (String job : ids) {
            try {
                engine.ensureStopped(job);
            } catch (Exception | AssertionError error) {
                failure = append(failure, error);
            }
        }
        if (failure == null) {
            pendingCommands.removeAll(owned);
            jobs.removeAll(ids);
        } else {
            cleanupUnproven = true;
        }
        return failure;
    }

    /**
     * Observes actual exit and exceptional result independently while preserving earlier cleanup
     * failures.
     */
    private static Throwable settle(Command<?> command, int seconds, Throwable failure) {
        try {
            assertTrue(
                    command.exited.await(seconds, TimeUnit.SECONDS),
                    "Owned invocation did not exit");
        } catch (Exception | AssertionError error) {
            failure = append(failure, error);
        }
        try {
            command.result.get(1, TimeUnit.SECONDS);
        } catch (Exception | AssertionError error) {
            failure = append(failure, error);
        }
        return failure;
    }

    /**
     * Startup and AfterAll share one final owner so suppressed interruption is not signaled before
     * remaining resource closers and executor joins have had their opportunity to run.
     */
    private Throwable closeOwners(Throwable failure) {
        if (engine != null) {
            failure = append(failure, cleanupJobs(new ArrayList<>(jobs), true));
            if (fixtureInvocation != null) {
                try {
                    engine.touch("stop");
                } catch (Exception | AssertionError error) {
                    failure = append(failure, error);
                }
                try {
                    success(server.get(15, TimeUnit.SECONDS));
                } catch (Exception | AssertionError error) {
                    failure = append(failure, error);
                }
                if (fixtureInvocation.exited.getCount() != 0) {
                    fixtureInvocation.cancel();
                }
                failure = settle(fixtureInvocation, 15, failure);
                pendingCommands.remove(fixtureInvocation);
            }
            // A failed startup/control may still be running; settle it before container teardown.
            for (Command<?> command : new ArrayList<>(pendingCommands)) {
                if ("@control".equals(command.job)) {
                    command.cancel();
                    failure = settle(command, 30, failure);
                }
            }
            try {
                engine.shutdownOwned();
            } catch (Exception | AssertionError error) {
                failure = append(failure, error);
            }
        }
        // All control callbacks still have actual-exit/result obligations, including failed ones.
        for (Command<?> command : new ArrayList<>(pendingCommands)) {
            command.cancel();
            failure = settle(command, 30, failure);
        }
        try {
            for (Runnable abandoned : tasks.shutdownNow()) {
                if (abandoned instanceof Command) {
                    ((Command<?>) abandoned).neverStarted();
                }
            }
            assertTrue(tasks.awaitTermination(30, TimeUnit.SECONDS), "Owned executor did not stop");
        } catch (Exception | AssertionError error) {
            failure = append(failure, error);
        }
        return failure;
    }

    /**
     * Samples the native server clock only after final transaction receipts expose a partial page.
     * Stored ordinary points are selected explicitly; final ACKs and savepoints cannot qualify.
     */
    private long awaitOrdinary(String name, String job, long after) {
        long observedAt = engine.checkpointClock(job);
        long[] accepted = {-1};
        Awaitility.await()
                .atMost(20, TimeUnit.SECONDS)
                .until(
                        () -> {
                            int count = persisted(name).size();
                            long checkpoint = engine.ordinaryCheckpoint(job, after, observedAt);
                            if (count > 0 && count < 20 && checkpoint > after) {
                                accepted[0] = checkpoint;
                                return true;
                            }
                            return false;
                        });
        return accepted[0];
    }

    /**
     * Compares complete receipt rows as a multiset without relying on directory iteration order.
     * Sorting preserves duplicate cardinality and every actual output field and payload value.
     */
    private static List<String> sortedReceipts(List<JsonNode> rows) {
        List<String> values = new ArrayList<>();
        for (JsonNode row : rows) {
            values.add(row.toString());
        }
        Collections.sort(values);
        return values;
    }

    private static String observations(String finalValue) {
        String[] pairs = new String[128];
        for (int index = 0; index < 64; index++) {
            pairs[index * 2] = LocalDate.of(2026, 1, 1).plusDays(index).toString();
            pairs[index * 2 + 1] =
                    "{\"4. close\":\""
                            + index
                            + ".0000\",\"nested\":{\"value\":\""
                            + (index == 63 ? finalValue : "stable")
                            + "\"}}";
        }
        return series(DAILY_ENVELOPE, pairs);
    }

    /**
     * Records only interruption caught on the current caller of a native control callback.
     * Background callback failures keep their cause without inventing a caller cancellation signal.
     */
    private static final class ControlFailure extends IllegalStateException {
        private final boolean callerInterrupted;

        private ControlFailure(Throwable cause) {
            super("Owned Alpha Vantage control failed", cause);
            callerInterrupted = cause instanceof InterruptedException;
        }
    }

    /**
     * Uses the native master JSON API with finite connection/read and response admission budgets.
     * Each connection is closed by this caller; it does not own the source's provider transport.
     */
    private static JsonNode request(URL address, ObjectNode body) throws IOException {
        HttpURLConnection connection = (HttpURLConnection) address.openConnection();
        connection.setConnectTimeout(5000);
        connection.setReadTimeout(5000);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        try {
            if (body != null) {
                byte[] bytes = body.toString().getBytes(StandardCharsets.UTF_8);
                connection.setRequestMethod("POST");
                connection.setDoOutput(true);
                connection.setRequestProperty("Content-Type", "application/json");
                connection.setFixedLengthStreamingMode(bytes.length);
                try (OutputStream output = connection.getOutputStream()) {
                    output.write(bytes);
                }
            }
            assertEquals(200, connection.getResponseCode());
            try (InputStream input = connection.getInputStream();
                    ByteArrayOutputStream bytes = new ByteArrayOutputStream()) {
                byte[] buffer = new byte[4096];
                for (int count; (count = input.read(buffer)) != -1; ) {
                    if (System.nanoTime() - deadline >= 0 || count > 1024 * 1024 - bytes.size()) {
                        throw new IOException("Native test REST response exceeded budget");
                    }
                    bytes.write(buffer, 0, count);
                }
                return JSON.readTree(bytes.toByteArray());
            }
        } finally {
            connection.disconnect();
        }
    }

    private static Throwable append(Throwable primary, Throwable next) {
        if (primary == null) {
            return next;
        }
        if (next != null && next != primary) {
            primary.addSuppressed(next);
        }
        return primary;
    }

    private static boolean cleanupInterrupted(Throwable failure) {
        if (failure instanceof InterruptedException
                || failure instanceof ControlFailure
                        && ((ControlFailure) failure).callerInterrupted) {
            return true;
        }
        if (failure != null) {
            for (Throwable suppressed : failure.getSuppressed()) {
                if (cleanupInterrupted(suppressed)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Signals only directly caught cleanup interruption hidden under another final primary.
     * Background causes are never traversed, and all owners call this after their final joins.
     */
    private void rethrow(Throwable failure) throws Exception {
        if (deferredCallerInterrupt.get()) {
            deferredCallerInterrupt.remove();
            Thread.currentThread().interrupt();
        }
        if (!(failure instanceof InterruptedException) && cleanupInterrupted(failure)) {
            Thread.currentThread().interrupt();
        }
        if (failure instanceof AssertionError) {
            throw (AssertionError) failure;
        }
        if (failure instanceof Exception) {
            throw (Exception) failure;
        }
    }

    /**
     * Controls one test job through SeaTunnel configuration variables so each scenario can vary
     * query, pacing and size bounds without changing the container.
     */
    private static final class Settings {
        private final String name;
        private final String resource;
        private String url = URL;
        private String interval = "5min";
        private boolean adjusted;
        private String size = "compact";
        private int bytes = 8388608;
        private int records = 50000;
        private int attempts = 3;
        private int requests = 24;
        private int deadline = 30000;
        private int pacing = 1;

        private Settings(String name, String resource) {
            this.name = name;
            this.resource = resource;
        }

        private Settings withPacing(int milliseconds) {
            pacing = milliseconds;
            return this;
        }

        /**
         * Adds the new engine-only throttle variable without changing any original scenario args.
         * Query options and its restored identity remain exactly those returned by variables().
         */
        private String[] throttledVariables(int rate) {
            List<String> arguments = new ArrayList<>(Arrays.asList(variables()));
            arguments.add("vantage.rate=" + rate);
            return arguments.toArray(new String[0]);
        }

        private String[] variables() {
            return new String[] {
                "vantage.url=" + url,
                "vantage.token=" + AlphaVantageFixture.TOKEN,
                "vantage.symbol=" + AlphaVantageFixture.SYMBOL,
                "vantage.resource=" + resource,
                "vantage.interval=" + interval,
                "vantage.adjusted=" + adjusted,
                "vantage.size=" + size,
                "vantage.bytes=" + bytes,
                "vantage.records=" + records,
                "vantage.attempts=" + attempts,
                "vantage.requests=" + requests,
                "vantage.deadline=" + deadline,
                "vantage.pacing=" + pacing,
                "vantage.output=" + name
            };
        }
    }

    /**
     * Connects Zeta to a trusted local HTTPS fixture while keeping the supported hostname intact.
     *
     * <p>CLI and Docker callbacks retain both their native result and actual invocation lifetime.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String ROOT = "/tmp/alpha-vantage-fixture";
        private final Path work;
        private final AlphaVantageIT owner;

        private Engine(AlphaVantageIT owner, Path directory) {
            this.owner = owner;
            this.work = directory;
        }

        @Override
        public Container.ExecResult savepointJob(String job)
                throws IOException, InterruptedException {
            return waitResult(owner.launch(job, () -> super.savepointJob(job)), 60);
        }

        @Override
        public Container.ExecResult cancelJob(String job) throws IOException, InterruptedException {
            return waitResult(owner.launch(job, () -> super.cancelJob(job)), 45);
        }

        @Override
        public Container.ExecResult restoreJob(String config, String job, String... variables)
                throws IOException, InterruptedException {
            return waitResult(
                    owner.launch(job, () -> super.restoreJob(config, job, variables)), 150);
        }

        @Override
        public String getJobStatus(String job) {
            return rest("/job-info/" + job, null).path("jobStatus").asText("");
        }

        @Override
        public long getCompletedCheckpointCount(String job) {
            JsonNode pipelines = rest("/jobs/checkpoints/" + job, null).path("pipelines");
            return pipelines.isEmpty()
                    ? 0
                    : pipelines.get(0).path("counts").path("completed").asLong();
        }

        @Override
        public String getServerLogs() {
            return controlled(super::getServerLogs);
        }

        /**
         * Samples this job server clock after the caller has observed final transaction receipts.
         */
        long checkpointClock(String job) {
            JsonNode overview = rest("/jobs/checkpoints/" + job, null);
            assertEquals(job, overview.path("jobId").asText());
            long clock = overview.path("generatedAt").asLong(-1);
            assertTrue(clock > 0, "Native checkpoint overview must contain server clock");
            return clock;
        }

        /**
         * Selects only a later stored ordinary checkpoint for this job, excluding final ACK and
         * savepoint metadata.
         */
        long ordinaryCheckpoint(String job, long after, long observedAt) {
            JsonNode overview = rest("/jobs/checkpoints/" + job, null);
            if (!job.equals(overview.path("jobId").asText())) {
                return -1;
            }
            for (JsonNode pipeline : overview.path("pipelines")) {
                JsonNode latest = pipeline.path("latestCompleted");
                if ("checkpoint".equals(latest.path("checkpointType").asText())
                        && "COMPLETED".equals(latest.path("status").asText())
                        && latest.path("checkpointId").asLong(-1) > after
                        && latest.path("triggerTimestamp").asLong(-1) > observedAt) {
                    return latest.path("checkpointId").asLong();
                }
            }
            return -1;
        }

        @Override
        protected String getJavaToolOptions() {
            return "-Djavax.net.ssl.trustStore="
                    + ROOT
                    + "/trust.jks -Djavax.net.ssl.trustStoreType=JKS"
                    + " -Djavax.net.ssl.trustStorePassword="
                    + AlphaVantageFixture.PASSWORD;
        }

        @Override
        protected void executeExtraCommands(GenericContainer<?> runtime) throws IOException {
            runtime.withExtraHost(AlphaVantageFixture.HOST, "127.0.0.1");
            for (String filename : Arrays.asList("trusted.p12", "untrusted.p12", "trust.jks")) {
                runtime.withCopyFileToContainer(
                        MountableFile.forHostPath(work.resolve(filename)), ROOT + "/" + filename);
            }
            String path = AlphaVantageFixture.class.getPackage().getName().replace('.', '/');
            for (String filename :
                    Arrays.asList("AlphaVantageFixture.class", "AlphaVantageFixture$Step.class")) {
                try {
                    runtime.withCopyFileToContainer(
                            MountableFile.forHostPath(
                                    Paths.get(
                                            AlphaVantageFixture.class
                                                    .getResource(filename)
                                                    .toURI())),
                            ROOT + "/classes/" + path + "/" + filename);
                } catch (URISyntaxException e) {
                    throw new IOException("Cannot stage the independent HTTPS fixture", e);
                }
            }
        }

        /**
         * Keeps container startup and partial failure inside an owned, finitely observed callback.
         * Final teardown still runs if startup fails or its caller stops waiting.
         */
        private void startOwned() {
            controlled(
                    () -> {
                        super.startUp();
                        return null;
                    },
                    150);
        }

        /**
         * Owns the native container closer through its actual callback exit before the executor is
         * shut down.
         */
        private void shutdownOwned() {
            controlled(
                    () -> {
                        super.tearDown();
                        return null;
                    },
                    40);
        }

        /**
         * Rechecks initial admission, force-stops a nonterminal job and requires native
         * acknowledgement and terminal status.
         */
        private void ensureStopped(String job) throws InterruptedException {
            String state = getJobStatus(job);
            if (state.isEmpty()) {
                // Recheck a possible admission gap; cleanup also repeats this after actual exit.
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                do {
                    state = getJobStatus(job);
                    if (!state.isEmpty()) {
                        break;
                    }
                    Thread.sleep(100);
                } while (System.nanoTime() - until < 0);
            }
            if (state.isEmpty() || terminal(state)) {
                return;
            }
            JsonNode ack =
                    rest("/stop-job", JSON.createObjectNode().put("jobId", job).put("force", true));
            assertEquals(job, ack.path("jobId").asText());
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                String current = getJobStatus(job);
                                return current.isEmpty() || terminal(current);
                            });
        }

        private static boolean terminal(String state) {
            return Arrays.asList("FINISHED", "FAILED", "CANCELED", "SAVEPOINT_DONE", "UNKNOWABLE")
                    .contains(state);
        }

        private JsonNode rest(String path, ObjectNode body) {
            try {
                return request(
                        new URL("http", server.getHost(), server.getMappedPort(8080), path), body);
            } catch (IOException error) {
                throw new IllegalStateException("Alpha Vantage test master request failed", error);
            }
        }

        /**
         * Owns native Docker callback exit as well as its value before allowing fixture reuse. A
         * failed settlement remains registered and poisons further scenarios until final cleanup.
         */
        private <T> T controlled(Callable<T> action) {
            return controlled(action, 20);
        }

        /**
         * Retains caller-origin interruption until the final owner has attempted every remaining
         * resource join.
         */
        private <T> T controlled(Callable<T> action, int seconds) {
            Command<T> command = owner.launch("@control", action);
            try {
                T result = waitResult(command, seconds);
                assertTrue(
                        command.exited.await(5, TimeUnit.SECONDS), "Control callback did not exit");
                owner.pendingCommands.remove(command);
                return result;
            } catch (InterruptedException error) {
                owner.cleanupUnproven = true;
                owner.deferredCallerInterrupt.set(true);
                // This call cannot expose checked interruption; preserve it at the final owner.
                throw new ControlFailure(error);
            } catch (IOException | AssertionError error) {
                owner.cleanupUnproven = true;
                throw new ControlFailure(error);
            }
        }

        private Container.ExecResult runFixture() throws Exception {
            return server.execInContainer(
                    "java", "-cp", ROOT + "/classes", AlphaVantageFixture.class.getName(), ROOT);
        }

        private void install(Path data, String filename) {
            controlled(
                    () -> {
                        server.copyFileToContainer(
                                MountableFile.forHostPath(data), ROOT + "/" + filename);
                        return null;
                    });
        }

        private boolean exists(String file) throws Exception {
            return controlled(() -> server.execInContainer("test", "-f", ROOT + "/" + file))
                            .getExitCode()
                    == 0;
        }

        private void touch(String file) throws Exception {
            success(controlled(() -> server.execInContainer("touch", ROOT + "/" + file)));
        }

        private List<String> lines(String file) throws Exception {
            if (!exists(file)) {
                return Collections.emptyList();
            }
            Container.ExecResult result =
                    controlled(() -> server.execInContainer("cat", ROOT + "/" + file));
            success(result);
            return readLines(result.getStdout());
        }

        private List<String> rows(String name) throws Exception {
            String dir = "/tmp/seatunnel_mnt/vantage-" + name;
            Container.ExecResult result =
                    controlled(
                            () ->
                                    server.execInContainer(
                                            "sh",
                                            "-c",
                                            "if [ -d "
                                                    + dir
                                                    + " ]; then find "
                                                    + dir
                                                    + " -maxdepth 1 -type f -name 'receipt_*' "
                                                    + "-exec sh -c 'for f do cat \"$f\"; printf \"\\n\"; done' sh {} +; fi"));
            success(result);
            return readLines(result.getStdout());
        }

        private static List<String> readLines(String output) {
            List<String> lines = new ArrayList<>();
            for (String line : output.split("\\r?\\n")) {
                if (!line.trim().isEmpty()) {
                    lines.add(line);
                }
            }
            return lines;
        }
    }
}
